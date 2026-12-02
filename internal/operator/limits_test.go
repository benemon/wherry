package operator

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	json "encoding/json/v2"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benemon/wherry/internal/kafkatest"
	"github.com/benemon/wherry/internal/telemetry"
	"github.com/benemon/wherry/internal/wire"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"gopkg.in/yaml.v3"
)

// A pool record written before the limits existed, as EncodeRecord writes modelTerms.
const poolRecordWithoutLimits = `{"v":2,"kind":"pool","pool":"pool-a","terms":{"agents":[{"name":"agent-a","credentials":[{"name":"model","env":"MODEL_API_KEY"}]}],"default_agent":"agent-a","delivery_limit":3,"lock_duration_ms":15000,"producer_byte_rate":1000000,"request_percentage":50},"at_ms":1}`

func TestPoolLimitsDefaultWhereTermsLeaveThemOut(t *testing.T) {
	terms := modelTerms()
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != poolRecordWithoutLimits {
		t.Fatalf("encoded %s, want the record without limits", encoded)
	}
	record, err := DecodeRecord([]byte(poolRecordWithoutLimits))
	if err != nil {
		t.Fatal(err)
	}
	state, err := Fold([]Record{record})
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Pools["pool-a"]; got.OutputLimit != 8<<20 || got.StartByLimitMS != Millis((72*time.Hour).Milliseconds()) {
		t.Fatalf("defaults %#v, want 8 MiB and a 72h start_by_limit", got)
	}
	terms.OutputLimit = 2000
	state, err = Fold([]Record{{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}})
	if got := state.Pools["pool-a"]; err != nil || got.OutputLimit != 2000 {
		t.Fatalf("limit %d, %v; want the terms' own", got.OutputLimit, err)
	}
	terms.OutputLimit = -1
	if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms}); err == nil {
		t.Fatal("encoded a negative output limit")
	}
}

func TestReplyLimit(t *testing.T) {
	record, err := DecodeRecord([]byte(poolRecordWithoutLimits))
	if err != nil {
		t.Fatal(err)
	}
	state, err := Fold([]Record{record})
	if got := state.Pools["pool-a"].ReplyLimit; err != nil || got != 1<<20 || DefaultReplyLimit != 1<<20 {
		t.Fatalf("reply limit %d, %v; want the 1 MiB default", got, err)
	}
	terms := modelTerms()
	terms.OutputLimit, terms.ReplyLimit = 4<<20, 2<<20
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil || !bytes.Contains(encoded, []byte(`"reply_limit":2097152`)) {
		t.Fatalf("encoded %s, %v; want the terms' reply_limit", encoded, err)
	}
	var parsed Terms
	if err := yaml.Unmarshal([]byte("reply_limit: 3000\n"), &parsed); err != nil || parsed.ReplyLimit != 3000 {
		t.Fatalf("YAML reply_limit %d, %v", parsed.ReplyLimit, err)
	}
	terms.OutputLimit = 1000
	state, err = Fold([]Record{{Kind: "pool", Pool: "pool-a", Terms: &Terms{Agents: terms.Agents, DefaultAgent: terms.DefaultAgent,
		DeliveryLimit: 3, LockDurationMS: 15000, ProducerByteRate: 1, RequestPercentage: 1, OutputLimit: 1000}, AtMS: 1}})
	if got := state.Pools["pool-a"].ReplyLimit; err != nil || got != 1000 {
		t.Fatalf("reply limit %d, %v; want an output limit under the default", got, err)
	}
	for name, limit := range map[string]int64{"negative": -1, "over the output limit": 1001} {
		terms.ReplyLimit = limit
		if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms}); err == nil {
			t.Errorf("encoded a reply limit %s", name)
		}
	}
	terms.ReplyLimit = 1000
	if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}); err != nil {
		t.Fatalf("a reply limit at the output limit: %v", err)
	}
}

// The largest results carry a reply entry, so the measured result stays the largest a receiver writes.
func TestLargestResultsCarryAReply(t *testing.T) {
	feed, err := largestRecords()
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range feed {
		if !strings.HasPrefix(record.name, "a result") {
			continue
		}
		payload, err := base64.RawURLEncoding.DecodeString(string(bytes.Split(record.value, []byte("."))[1]))
		if err != nil {
			t.Fatal(err)
		}
		var result wire.Result
		var metadata wire.ResultMetadata
		if json.Unmarshal(payload, &result) != nil || json.Unmarshal(result.Task.Metadata, &metadata) != nil {
			t.Fatalf("%s does not decode", record.name)
		}
		if metadata.Reply == nil || !metadata.Reply.Cut || metadata.Reply.Size != math.MaxInt64 {
			t.Errorf("%s carries reply %+v; want one at its bounds", record.name, metadata.Reply)
		}
	}
}

func topicRetention(t *testing.T, service *Service, topic string) int64 {
	t.Helper()
	values, err := service.topicRetentions(context.Background(), topic)
	if err != nil {
		t.Fatal(err)
	}
	return values[topic]
}

func setTopicRetention(t *testing.T, service *Service, topic string, value int64) {
	t.Helper()
	setTopicConfig(t, service, topic, "retention.ms", strconv.FormatInt(value, 10))
}

func setTopicConfig(t *testing.T, service *Service, topic, name, value string) {
	t.Helper()
	responses, err := kadm.NewClient(service.Operator).AlterTopicConfigs(context.Background(), []kadm.AlterConfig{{Op: kadm.SetConfig, Name: name, Value: &value}}, topic)
	if err == nil {
		err = responses[0].Err
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestPoolApplyCreateSetsDerivedRetentionOnNewAndExistingTopics(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	want := int64(367200000)
	topics := []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")}
	for _, topic := range topics {
		if got := topicRetention(t, service, topic); got != want {
			t.Fatalf("%s retention.ms = %d, want %d, the 72h start_by_limit plus the 6h run cap and 24h margin", topic, got, want)
		}
		setTopicRetention(t, service, topic, 1)
		setTopicConfig(t, service, topic, "message.timestamp.type", "CreateTime")
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	types, err := service.topicConfigs(ctx, "message.timestamp.type", topics...)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range topics {
		if got := topicRetention(t, service, topic); got != want {
			t.Fatalf("existing %s retention.ms = %d, want %d", topic, got, want)
		}
		if types[topic] != "LogAppendTime" {
			t.Fatalf("existing %s message.timestamp.type = %q, want LogAppendTime", topic, types[topic])
		}
	}
}

// A run submitted five days ago under a 10-day start_by_limit keeps its task record and events after an update to the
// 72h default, whose derived retention is under five days.
func TestPoolApplyUpdateNeverLowersPoolTopicRetention(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	terms := modelTerms()
	terms.StartByLimitMS = Millis((10 * 24 * time.Hour).Milliseconds())
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	addModelReceiver(t, service, "receiver-a")
	want := int64(terms.StartByLimitMS) + MaxRunDurationMS + retentionMarginMS
	topics := []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")}
	for _, topic := range topics {
		setTopicConfig(t, service, topic, "message.timestamp.type", "CreateTime")
		if err := service.Operator.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("run-a"), Timestamp: time.Now().Add(-5 * 24 * time.Hour)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	cluster.ApplyRetention()
	starts, err := kadm.NewClient(service.Operator).ListStartOffsets(ctx, topics...)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range topics {
		if got := topicRetention(t, service, topic); got != want {
			t.Fatalf("%s retention.ms = %d, want %d, the 10-day terms' own", topic, got, want)
		}
		if start, _ := starts.Lookup(topic, 0); start.Err != nil || start.Offset != 0 {
			t.Fatalf("%s starts at %d, %v; want the pending run's record kept", topic, start.Offset, start.Err)
		}
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check = %v; want retention above the derived floor accepted", err)
	}
}

// A longer start_by_limit is recorded only after the pool topics' retention is raised to it: the terms record failing
// leaves the old terms over the raised retention.
func TestPoolApplyUpdateRaisesRetentionBeforeLongerTerms(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	terms := modelTerms()
	terms.StartByLimitMS = Millis((10 * 24 * time.Hour).Milliseconds())
	want := int64(terms.StartByLimitMS) + MaxRunDurationMS + retentionMarginMS
	cluster.ControlKey(int16(kmsg.Produce), func(request kmsg.Request) (kmsg.Response, error, bool) {
		produce := request.(*kmsg.ProduceRequest)
		response := produce.ResponseKind().(*kmsg.ProduceResponse)
		for _, topic := range produce.Topics {
			refused := kmsg.NewProduceResponseTopic()
			refused.Topic, refused.TopicID = topic.Topic, topic.TopicID
			for _, partition := range topic.Partitions {
				failed := kmsg.NewProduceResponseTopicPartition()
				failed.Partition, failed.ErrorCode = partition.Partition, kerr.PolicyViolation.Code
				refused.Partitions = append(refused.Partitions, failed)
			}
			response.Topics = append(response.Topics, refused)
		}
		return response, nil, true
	})
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err == nil || !strings.Contains(err.Error(), "write operator record") {
		t.Fatalf("pool apply = %v; want the terms record refused", err)
	}
	for _, topic := range []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")} {
		if got := topicRetention(t, service, topic); got != want {
			t.Fatalf("%s retention.ms = %d, want %d raised before the terms", topic, got, want)
		}
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].StartByLimitMS != Millis((72*time.Hour).Milliseconds()) {
		t.Fatalf("pool-a terms %+v, %v; want the old 72h start_by_limit", state.Pools["pool-a"], err)
	}
}

// An alteration the broker acknowledges but never applies fails pool apply after topicWait and records no terms.
func TestPoolApplyUpdateFailsOnRetentionNotApplied(t *testing.T) {
	t.Parallel()
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	terms := modelTerms()
	terms.StartByLimitMS = Millis((10 * 24 * time.Hour).Milliseconds())
	cluster.ControlKey(int16(kmsg.IncrementalAlterConfigs), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		alter := request.(*kmsg.IncrementalAlterConfigsRequest)
		response := alter.ResponseKind().(*kmsg.IncrementalAlterConfigsResponse)
		for _, resource := range alter.Resources {
			altered := kmsg.NewIncrementalAlterConfigsResponseResource()
			altered.ResourceType, altered.ResourceName = resource.ResourceType, resource.ResourceName
			response.Resources = append(response.Resources, altered)
		}
		return response, nil, true
	})
	_, err := service.PoolApplied(ctx, "pool-a", terms, false)
	if err == nil || err.Error() != "configure topics "+modelTopic("pool-a")+": not applied within 10s" {
		t.Fatalf("pool apply = %v; want the unapplied retention reported", err)
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].StartByLimitMS != Millis((72*time.Hour).Milliseconds()) {
		t.Fatalf("pool-a terms %+v, %v; want the old 72h start_by_limit", state.Pools["pool-a"], err)
	}
}

// A describe failing after an accepted alteration confirms nothing: one that then shows the old retention fails pool
// update after topicWait and leaves the old terms.
func TestPoolApplyUpdateFailsOnRetentionDescribeFailingThenOld(t *testing.T) {
	t.Parallel()
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	terms := modelTerms()
	terms.StartByLimitMS = Millis((10 * 24 * time.Hour).Milliseconds())
	var altered atomic.Bool
	cluster.ControlKey(int16(kmsg.IncrementalAlterConfigs), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		altered.Store(true)
		alter := request.(*kmsg.IncrementalAlterConfigsRequest)
		response := alter.ResponseKind().(*kmsg.IncrementalAlterConfigsResponse)
		for _, resource := range alter.Resources {
			accepted := kmsg.NewIncrementalAlterConfigsResponseResource()
			accepted.ResourceType, accepted.ResourceName = resource.ResourceType, resource.ResourceName
			response.Resources = append(response.Resources, accepted)
		}
		return response, nil, true
	})
	cluster.ControlKey(int16(kmsg.DescribeConfigs), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		if !altered.Swap(false) {
			return nil, nil, false
		}
		describe := request.(*kmsg.DescribeConfigsRequest)
		response := describe.ResponseKind().(*kmsg.DescribeConfigsResponse)
		for _, resource := range describe.Resources {
			failed := kmsg.NewDescribeConfigsResponseResource()
			failed.ResourceType, failed.ResourceName, failed.ErrorCode = resource.ResourceType, resource.ResourceName, kerr.UnknownServerError.Code
			response.Resources = append(response.Resources, failed)
		}
		return response, nil, true
	})
	_, err := service.PoolApplied(ctx, "pool-a", terms, false)
	if err == nil || err.Error() != "configure topics "+modelTopic("pool-a")+": not applied within 10s" {
		t.Fatalf("pool apply = %v; want the old retention after the failed describe reported", err)
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].StartByLimitMS != Millis((72*time.Hour).Milliseconds()) {
		t.Fatalf("pool-a terms %+v, %v; want the old 72h start_by_limit", state.Pools["pool-a"], err)
	}
}

// pool apply refuses a pre-existing pool topic with more than one partition before it records the pool.
func TestPoolApplyCreateRefusesAPartitionedTopicBeforeRecording(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	responses, err := kadm.NewClient(service.Operator).CreateTopics(ctx, 2, -1, nil, PoolEventsTopic("pool-a"))
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.PoolApplied(ctx, "pool-a", modelTerms(), false)
	if err == nil || err.Error() != "topic wherry.pool.pool-a.events has 2 partitions, want 1" {
		t.Fatalf("pool apply = %v; want the partitioned events topic refused", err)
	}
	if state, err := service.LoadState(ctx); err != nil || len(state.Pools) != 0 {
		t.Fatalf("pools %v, %v; want none recorded", state.Pools, err)
	}
}

// pool apply --dry-run on a cluster without wherry.operator creates no topic and finds no pool.
func TestPoolApplyDryRunCreatesNoTopic(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	admin := kadm.NewClient(service.Operator)
	responses, err := admin.DeleteTopics(ctx, OperatorTopic, telemetry.TraceTopic(""), RequestsTopic)
	if err == nil {
		err = responses.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), true); err != nil {
		t.Fatalf("pool apply --dry-run = %v", err)
	}
	// kadm's ListTopics answers from cached metadata, which lists a topic the dry run found absent.
	response, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, service.Operator)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Topics) != 0 {
		t.Fatalf("dry run left %d topics, first %s; want none", len(response.Topics), *response.Topics[0].Topic)
	}
}

// pool apply --dry-run refuses a tasks or events topic with more than one partition as the real apply does, for a new
// pool and an existing one.
func TestPoolApplyDryRunRefusesAPartitionedTopic(t *testing.T) {
	for _, existing := range []bool{false, true} {
		for _, topic := range []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")} {
			t.Run(fmt.Sprintf("existing=%t/%s", existing, topic), func(t *testing.T) {
				_, service, closeFixture := kfakeService(t)
				defer closeFixture()
				ctx := context.Background()
				if existing {
					poolWithReceiver(t, service)
					addPartition(t, service, topic)
				} else {
					responses, err := kadm.NewClient(service.Operator).CreateTopics(ctx, 2, -1, nil, topic)
					if err == nil {
						err = responses.Error()
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				want := "topic " + topic + " has 2 partitions, want 1"
				if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), true); err == nil || err.Error() != want {
					t.Fatalf("pool apply --dry-run = %v; want %q", err, want)
				}
				if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err == nil || err.Error() != want {
					t.Fatalf("pool apply = %v; want %q", err, want)
				}
			})
		}
	}
}

// onePartition reports a metadata error other than an absent topic as that error, never as a count of partitions
// (agb-r11i).
func TestOnePartitionReportsAMetadataError(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	var refused atomic.Bool
	cluster.ControlKey(kmsg.Metadata.Int16(), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		metadata := request.(*kmsg.MetadataRequest)
		events := func(topic kmsg.MetadataRequestTopic) bool {
			return topic.Topic != nil && *topic.Topic == PoolEventsTopic("pool-a")
		}
		if !slices.ContainsFunc(metadata.Topics, events) || refused.Swap(true) {
			return nil, nil, false
		}
		response := metadata.ResponseKind().(*kmsg.MetadataResponse)
		for _, requested := range metadata.Topics {
			topic := kmsg.NewMetadataResponseTopic()
			topic.Topic, topic.ErrorCode = requested.Topic, kerr.UnknownTopicOrPartition.Code
			if *requested.Topic == PoolEventsTopic("pool-a") {
				topic.ErrorCode = kerr.TopicAuthorizationFailed.Code
			}
			response.Topics = append(response.Topics, topic)
		}
		return response, nil, true
	})
	err := service.onePartition(context.Background(), true, modelTopic("pool-a"), PoolEventsTopic("pool-a"))
	if err == nil || !strings.HasPrefix(err.Error(), "topic wherry.pool.pool-a.events: TOPIC_AUTHORIZATION_FAILED") {
		t.Fatalf("onePartition = %v; want the events topic's authorisation error", err)
	}
}

// A pool apply whose topic creation fails after it records the pool is completed by pool apply with the same terms;
// other terms then update the pool.
func TestPoolApplyRetryCompletesTheTopics(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	var refused atomic.Bool
	cluster.ControlKey(int16(kmsg.CreateTopics), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		create := request.(*kmsg.CreateTopicsRequest)
		if !slices.ContainsFunc(create.Topics, func(topic kmsg.CreateTopicsRequestTopic) bool { return topic.Topic == PoolEventsTopic("pool-a") }) || refused.Swap(true) {
			return nil, nil, false
		}
		response := create.ResponseKind().(*kmsg.CreateTopicsResponse)
		for _, topic := range create.Topics {
			failed := kmsg.NewCreateTopicsResponseTopic()
			failed.Topic, failed.ErrorCode = topic.Topic, kerr.PolicyViolation.Code
			response.Topics = append(response.Topics, failed)
		}
		return response, nil, true
	})
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err == nil || !strings.HasPrefix(err.Error(), "create topic wherry.pool.pool-a.") {
		t.Fatalf("pool apply = %v; want the pool topics' creation refused", err)
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].DeliveryLimit != modelTerms().DeliveryLimit {
		t.Fatalf("pools %v, %v; want pool-a recorded", state.Pools, err)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatalf("pool apply again = %v; want the topics completed", err)
	}
	addModelReceiver(t, service, "receiver-a")
	assertPoolTopicLayout(t, service, "pool-a")
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check after the completed create = %v", err)
	}
	terms := modelTerms()
	terms.DeliveryLimit = 4
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatalf("pool apply with other terms = %v", err)
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].DeliveryLimit != 4 {
		t.Fatalf("pools %v, %v; want pool-a's other terms recorded", state.Pools, err)
	}
}

// A progress topic's retention above the tasks topic's, here unlimited, survives pool apply and a receiver apply.
func TestProgressTopicRetentionIsNeverLowered(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := service.ReceiverAdd(ctx, modelConfig("receiver-a", "pool-a"), service.Broker, filepath.Join(t.TempDir(), "a.yaml")); err != nil {
		t.Fatal(err)
	}
	progress := ReceiverProgressTopic("receiver-a")
	setTopicRetention(t, service, progress, -1)
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if got := topicRetention(t, service, progress); got != -1 {
		t.Fatalf("%s retention.ms after pool apply = %d, want -1 kept", progress, got)
	}
	if err := service.ReceiverAdd(ctx, modelConfig("receiver-b", "pool-a"), service.Broker, filepath.Join(t.TempDir(), "b.yaml")); err != nil {
		t.Fatal(err)
	}
	if got := topicRetention(t, service, progress); got != -1 {
		t.Fatalf("%s retention.ms after receiver apply = %d, want -1 kept", progress, got)
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check = %v", err)
	}
}

// pool apply raises an events topic below an already longer tasks topic to the tasks topic's retention.
func TestPoolApplyUpdateRaisesEventsRetentionToTasks(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	tasks := (20 * 24 * time.Hour).Milliseconds()
	setTopicRetention(t, service, modelTopic("pool-a"), tasks)
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")} {
		if got := topicRetention(t, service, topic); got != tasks {
			t.Fatalf("%s retention.ms = %d, want %d, the tasks topic's", topic, got, tasks)
		}
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check = %v", err)
	}
}

// pool apply gives the tasks and events topics one partition and their own cleanup.policy=delete and
// retention.bytes=-1, so a broker-wide size limit deletes none of a pool's records.
func TestPoolApplyCreateSetsThePoolTopicLayout(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	responses, err := kadm.NewClient(service.Operator).AlterBrokerConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "log.retention.bytes", Value: kadm.StringPtr("1")}})
	if err == nil {
		err = responses[0].Err
	}
	if err != nil {
		t.Fatal(err)
	}
	poolWithReceiver(t, service)
	topics := []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")}
	for _, topic := range topics {
		if err := service.Operator.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("run-a")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	cluster.ApplyRetention()
	starts, err := kadm.NewClient(service.Operator).ListStartOffsets(ctx, topics...)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range topics {
		if start, _ := starts.Lookup(topic, 0); start.Err != nil || start.Offset != 0 {
			t.Fatalf("%s starts at %d, %v; want the record kept past the broker's log.retention.bytes", topic, start.Offset, start.Err)
		}
	}
	assertPoolTopicLayout(t, service, "pool-a")
}

// pool apply sets cleanup.policy=delete and retention.bytes=-1 on the tasks and events topics, and refuses, before it
// records the terms, a pool topic with more than one partition.
func TestPoolApplyUpdateEnforcesThePoolTopicLayout(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	poolWithReceiver(t, service)
	for _, topic := range []string{modelTopic("pool-a"), PoolEventsTopic("pool-a")} {
		setTopicConfig(t, service, topic, "cleanup.policy", "compact")
		setTopicConfig(t, service, topic, "retention.bytes", "1073741824")
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	assertPoolTopicLayout(t, service, "pool-a")
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check after pool apply = %v", err)
	}
	addPartition(t, service, PoolEventsTopic("pool-a"))
	terms := modelTerms()
	terms.DeliveryLimit = 4
	_, err := service.PoolApplied(ctx, "pool-a", terms, false)
	if err == nil || err.Error() != "topic wherry.pool.pool-a.events has 2 partitions, want 1" {
		t.Fatalf("pool apply = %v; want the partitioned events topic refused", err)
	}
	if state, err := service.LoadState(ctx); err != nil || state.Pools["pool-a"].DeliveryLimit != modelTerms().DeliveryLimit {
		t.Fatalf("pool-a terms %+v, %v; want the old terms", state.Pools["pool-a"], err)
	}
}

// assertPoolTopicLayout fails unless pool's tasks and events topics have one partition and their own
// cleanup.policy=delete and retention.bytes=-1.
func assertPoolTopicLayout(t *testing.T, service *Service, pool string) {
	t.Helper()
	topics := []string{modelTopic(pool), PoolEventsTopic(pool)}
	details, err := kadm.NewClient(service.Operator).ListTopics(context.Background(), topics...)
	if err != nil {
		t.Fatal(err)
	}
	resources, err := kadm.NewClient(service.Operator).DescribeTopicConfigs(context.Background(), topics...)
	if err != nil {
		t.Fatal(err)
	}
	for _, resource := range resources {
		if partitions := len(details[resource.Name].Partitions); partitions != 1 {
			t.Fatalf("%s has %d partitions, want 1", resource.Name, partitions)
		}
		configs := map[string]kadm.Config{}
		for _, config := range resource.Configs {
			configs[config.Key] = config
		}
		for name, want := range map[string]string{"cleanup.policy": "delete", "retention.bytes": "-1"} {
			if config := configs[name]; config.MaybeValue() != want || config.Source != kmsg.ConfigSourceDynamicTopicConfig {
				t.Fatalf("%s %s = %q from %v; want %q set on the topic", resource.Name, name, config.MaybeValue(), config.Source, want)
			}
		}
	}
}

func TestPoolApplyCreateRefusesStartByLimitPastFeedRetention(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	terms := modelTerms()
	terms.StartByLimitMS = 30 * 24 * 60 * 60 * 1000
	_, err := service.PoolApplied(context.Background(), "pool-a", terms, false)
	if err == nil || err.Error() != "start_by_limit requires tenant feed retention.ms of at least 2613600000" {
		t.Fatalf("pool apply = %v", err)
	}
}

func TestPoolApplyCreateRefusesAStartByLimitPastThePresignLimitWithStorage(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	terms := modelTerms()
	// The presigned PUT URLs must outlast the run by the upload grace.
	terms.StartByLimitMS = Millis((7*24*time.Hour - 6*time.Hour - UploadGrace + time.Millisecond).Milliseconds())
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatalf("pool apply without storage = %v", err)
	}
	terms.Storage = &Storage{Endpoint: "https://s3.example.test:8443", Bucket: "wherry-lab"}
	_, err := service.PoolApplied(ctx, "pool-b", terms, false)
	if err == nil || err.Error() != "start_by_limit plus the 6h run cap and the 10m upload grace exceeds 7 days, the longest an S3 SigV4 presigned URL lasts" {
		t.Fatalf("pool apply with storage = %v", err)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err == nil {
		t.Fatal("pool apply added storage under a start_by_limit past the presign limit")
	}
	terms.StartByLimitMS -= 1
	if _, err := service.PoolApplied(ctx, "pool-b", terms, false); err != nil {
		t.Fatalf("pool apply with storage at the presign limit = %v", err)
	}
}

func TestPoolApplyUpdateRefusesStartByLimitPastAnEntitledFeed(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err != nil {
		t.Fatal(err)
	}
	setTopicRetention(t, service, TenantTopic("tenant-a"), 280799999)
	_, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false)
	if err == nil || err.Error() != "topic wherry.tenant.tenant-a retention.ms 280799999 is below required 280800000" {
		t.Fatalf("pool apply = %v", err)
	}
}

func TestPoolApplyUpdateRefusesTermsThatStrandALiveReceiver(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	terms := modelTerms()
	terms.Agents = append(terms.Agents, AgentTerms{Name: "codex"})
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	config := ReceiverConfig{Receiver: "receiver-a", Pool: "pool-a", Profiles: []ProfileSettings{{Name: "profile-codex", Plugin: "fake", Agent: "codex"}},
		PluginSHA256: map[string]string{"fake": strings.Repeat("ab", 32)}}
	if err := service.ReceiverAdd(ctx, config, service.Broker, filepath.Join(t.TempDir(), "bundle.yaml")); err != nil {
		t.Fatal(err)
	}
	// A dry run reads the recorded state, so it refuses as the apply does.
	for _, dryRun := range []bool{true, false} {
		_, err := service.PoolApplied(ctx, "pool-a", modelTerms(), dryRun)
		if err == nil || err.Error() != "pool terms would strand live receivers: receiver receiver-a plugin fake profile profile-codex: receiver agent is outside pool terms" {
			t.Fatalf("pool apply without codex, dry run %t = %v", dryRun, err)
		}
	}
	if state, err := service.LoadState(ctx); err != nil || len(state.Pools["pool-a"].Agents) != 2 {
		t.Fatalf("pool-a terms %v, %v; want the terms with codex kept", state.Pools["pool-a"], err)
	}
	terms.Agents = terms.Agents[1:]
	terms.DefaultAgent = "codex"
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatalf("pool apply keeping codex = %v", err)
	}
}

func TestTenantAddRefusesAFeedBelowThePoolsStartByLimit(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := service.createTopics(ctx, "280799999", TenantTopic("tenant-a")); err != nil {
		t.Fatal(err)
	}
	err := entitleFixture(t, service, ctx, "tenant-a", "pool-a")
	if err == nil || err.Error() != "topic wherry.tenant.tenant-a retention.ms 280799999 is below required 280800000" {
		t.Fatalf("tenant add = %v", err)
	}
	if state, err := service.LoadState(ctx); err != nil || len(state.Entitlements) != 0 {
		t.Fatalf("entitlements %v, %v; want none written", state.Entitlements, err)
	}
}

func TestCheckReportsRetentionDrift(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*testing.T, *Service)
		want   string
	}{
		{"tasks below start_by_limit plus run time and margin", func(t *testing.T, service *Service) {
			setTopicRetention(t, service, modelTopic("pool-a"), 367199999)
		}, modelTopic("pool-a") + " retention.ms 367199999 is below required 367200000"},
		{"events below tasks", func(t *testing.T, service *Service) {
			setTopicRetention(t, service, modelTopic("pool-a"), 370000000)
		}, "wherry.pool.pool-a.events"},
		{"feed below start_by_limit plus run time", func(t *testing.T, service *Service) {
			setTopicRetention(t, service, TenantTopic("tenant-a"), 280799999)
		}, "wherry.tenant.tenant-a"},
		{"transcript topic below start_by_limit plus run time", func(t *testing.T, service *Service) {
			setTopicRetention(t, service, TenantTranscriptTopic("tenant-a"), 280799999)
		}, "wherry.tenant.tenant-a.transcript"},
		{"events not stamped by the broker", func(t *testing.T, service *Service) {
			setTopicConfig(t, service, PoolEventsTopic("pool-a"), "message.timestamp.type", "CreateTime")
		}, "wherry.pool.pool-a.events message.timestamp.type"},
		{"identity is not forever", func(t *testing.T, service *Service) {
			setTopicRetention(t, service, OperatorTopic, 1)
		}, "wherry.operator"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, service, closeFixture := kfakeService(t)
			defer closeFixture()
			ctx := context.Background()
			poolWithReceiver(t, service)
			if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err != nil {
				t.Fatal(err)
			}
			if err := service.Check(ctx); err != nil {
				t.Fatalf("check before drift: %v", err)
			}
			test.mutate(t, service)
			if err := service.Check(ctx); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("check = %v, want drift on %s", err, test.want)
			}
		})
	}
}

func setTopicLimit(t *testing.T, service *Service, topic, value string) {
	t.Helper()
	responses, err := kadm.NewClient(service.Operator).AlterTopicConfigs(context.Background(), []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "max.message.bytes", Value: &value}}, topic)
	if err == nil {
		err = responses[0].Err
	}
	if err != nil {
		t.Fatal(err)
	}
}

// kfake's brokers accept 1048588-byte batches, so franz-go's 1000012-byte producer maximum is the limit until the
// broker or the tasks topic sets a lower one.
func TestPoolApplyCreateRecordsTheRecordLimit(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	terms := modelTerms()
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	recorded := func() int64 {
		t.Helper()
		if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
			t.Fatal(err)
		}
		state, err := service.LoadState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return state.Pools["pool-a"].RecordLimit
	}
	if got := recorded(); got != 1000012 {
		t.Fatalf("record limit %d; want the producer maximum", got)
	}
	message := "1000000"
	responses, err := kadm.NewClient(service.Operator).AlterBrokerConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "message.max.bytes", Value: &message}})
	if err == nil {
		err = responses[0].Err
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := recorded(); got != 1000000 {
		t.Fatalf("record limit %d; want the broker's message.max.bytes", got)
	}
	// With a task topic that sets no limit of its own, the brokers' still bounds it.
	addModelReceiver(t, service, "receiver-a")
	if got := recorded(); got != 1000000 {
		t.Fatalf("record limit %d with a task topic; want the broker's message.max.bytes", got)
	}
	setTopicLimit(t, service, modelTopic("pool-a"), "600000")
	if got := recorded(); got != 600000 {
		t.Fatalf("record limit %d; want the task topic's max.message.bytes", got)
	}
	if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err != nil {
		t.Fatal(err)
	}
	// A tenant feed's own max.message.bytes overrides the brokers', so the largest result fits a feed above them.
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check = %v; want the feeds at %d to carry the largest result", err, FeedRecordLimit)
	}
	// Check measures the feeds as they stand; pool apply, which raises them first, and its dry run never see them low.
	setTopicLimit(t, service, TenantTopic("tenant-a"), "1200000")
	if err := service.Check(ctx); err == nil || !strings.Contains(err.Error(), "a result record is ") || !strings.Contains(err.Error(), "over the 1200000-byte record limit") {
		t.Fatalf("check = %v; want the result refused against the tenant feed's limit", err)
	}
	setTopicLimit(t, service, TenantTopic("tenant-a"), "400000")
	if err := service.Check(ctx); err == nil || !strings.Contains(err.Error(), "an output chunk record is ") || !strings.Contains(err.Error(), "over the 400000-byte record limit") {
		t.Fatalf("check = %v; want the output chunk refused against the tenant feed's limit", err)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", terms, true); err != nil {
		t.Fatalf("pool apply dry run = %v; want the feed measured at the limit the update raises it to", err)
	}
	if got := topicLimit(t, service, TenantTopic("tenant-a")); got != "400000" {
		t.Fatalf("dry run left the feed at %s; want it untouched", got)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check after pool apply = %v; want the feed raised", err)
	}
}

func topicLimit(t *testing.T, service *Service, topic string) string {
	t.Helper()
	values, err := service.topicConfigs(context.Background(), "max.message.bytes", topic)
	if err != nil {
		t.Fatal(err)
	}
	return values[topic]
}

// Every tenant feed and transcript topic is at FeedRecordLimit: host add and pool entitle create them there, and pool
// entitle, create and update raise existing ones to it. Check reports one below it, though the largest records fit.
func TestTenantFeedsTakeTheFeedRecordLimit(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	feeds := func(tenant string) []string { return []string{TenantTopic(tenant), TenantTranscriptTopic(tenant)} }
	atLimit := func(when string, topics ...string) {
		t.Helper()
		for _, topic := range topics {
			if got := topicLimit(t, service, topic); got != "2097152" {
				t.Fatalf("%s: %s max.message.bytes = %s, want 2097152", when, topic, got)
			}
		}
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := hostFixture(t, service, ctx, "tenant-a", "host-a", filepath.Join(t.TempDir(), "host.yaml")); err != nil {
		t.Fatal(err)
	}
	atLimit("host add", feeds("tenant-a")...)
	if err := service.createTopics(ctx, strconv.Itoa(tenantRetentionMS), feeds("tenant-b")...); err != nil {
		t.Fatal(err)
	}
	if err := entitleFixture(t, service, ctx, "tenant-b", "pool-a"); err != nil {
		t.Fatal(err)
	}
	atLimit("pool entitle on existing feeds", feeds("tenant-b")...)
	if err := entitleFixture(t, service, ctx, "tenant-c", "pool-a"); err != nil {
		t.Fatal(err)
	}
	atLimit("pool entitle", feeds("tenant-c")...)
	if err := service.Check(ctx); err != nil {
		t.Fatal(err)
	}
	for _, topic := range append(feeds("tenant-a"), feeds("tenant-b")...) {
		setTopicLimit(t, service, topic, "2000000")
		if err := service.Check(ctx); err == nil || err.Error() != "topic "+topic+" max.message.bytes 2000000 is below required 2097152" {
			t.Fatalf("check = %v; want %s reported below the feed record limit", err, topic)
		}
		setTopicLimit(t, service, topic, "2097152")
	}
	setTopicLimit(t, service, TenantTopic("tenant-a"), "1048588")
	setTopicLimit(t, service, TenantTranscriptTopic("tenant-b"), "1048588")
	if _, err := service.PoolApplied(ctx, "pool-b", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	atLimit("pool apply of a new pool", append(feeds("tenant-a"), feeds("tenant-b")...)...)
	setTopicLimit(t, service, TenantTopic("tenant-c"), "1048588")
	if _, err := service.PoolApplied(ctx, "pool-b", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	atLimit("pool apply again", feeds("tenant-c")...)
	if err := service.Check(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCheckReportsLimitsTheBrokerNoLongerCarries(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	// Terms that leave the output limit out are recorded without it; its default applies where the terms are read.
	records, err := readTopic(ctx, service.Operator, OperatorTopic)
	if err != nil || len(records) != 1 || strings.Contains(string(records[0].Value), "output_limit") {
		t.Fatalf("pool record %v, %v; want one without an output limit", records, err)
	}
	if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err != nil {
		t.Fatal(err)
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check before drift: %v", err)
	}
	setTopicLimit(t, service, TenantTopic("tenant-a"), "400000")
	if err := service.Check(ctx); err == nil || !strings.HasPrefix(err.Error(), "pool pool-a: ") || !strings.HasSuffix(err.Error(), "over the 400000-byte record limit") {
		t.Fatalf("check = %v; want the pool's drift reported", err)
	}
}

// A tenant feed whose limit pool entitle cannot raise, as a broker refusing the change leaves it, refuses the
// entitlement.
func TestTenantAddRefusesAFeedThePoolDoesNotFit(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := service.createTopics(ctx, strconv.Itoa(tenantRetentionMS), TenantTopic("tenant-a")); err != nil {
		t.Fatal(err)
	}
	setTopicLimit(t, service, TenantTopic("tenant-a"), "400000")
	// The broker acknowledges the change and keeps the limit.
	cluster.ControlKey(int16(kmsg.IncrementalAlterConfigs), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		alter := request.(*kmsg.IncrementalAlterConfigsRequest)
		response := alter.ResponseKind().(*kmsg.IncrementalAlterConfigsResponse)
		for _, resource := range alter.Resources {
			altered := kmsg.NewIncrementalAlterConfigsResponseResource()
			altered.ResourceType, altered.ResourceName = resource.ResourceType, resource.ResourceName
			response.Resources = append(response.Resources, altered)
		}
		return response, nil, true
	})
	if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err == nil || !strings.HasSuffix(err.Error(), "not applied within 10s") {
		t.Fatalf("tenant add = %v; want the tenant feed's limit unapplied", err)
	}
	if state, err := service.LoadState(ctx); err != nil || len(state.Entitlements) != 0 {
		t.Fatalf("entitlements %v, %v; want none written", state.Entitlements, err)
	}
}

func TestCheckFailsOnAMissingTenantFeed(t *testing.T) {
	_, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := entitleFixture(t, service, ctx, "tenant-a", "pool-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := kadm.NewClient(service.Operator).DeleteTopics(ctx, TenantTopic("tenant-a")); err != nil {
		t.Fatal(err)
	}
	if err := service.Check(ctx); err == nil || !strings.Contains(err.Error(), "describe topic wherry.tenant.tenant-a") {
		t.Fatalf("check = %v; want the missing feed reported", err)
	}
}

// The largest records are what the broker measures: on a real broker, a topic at the broker's defaults carries the
// largest chunks.
func TestLargestRecordsFitTheBrokerOnRealBroker(t *testing.T) {
	address := os.Getenv("WHERRY_KAFKA_TEST_BROKER")
	if address == "" {
		t.Skip("WHERRY_KAFKA_TEST_BROKER not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Uncompressed, the records' zeros weigh what incompressible outputs would.
	client, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RecordRetries(0), kgo.ProducerBatchMaxBytes(FeedRecordLimit))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	feed := PoolEventsTopic(strings.ReplaceAll("limits-"+time.Now().Format("150405.000000"), ".", ""))
	configs := map[string]*string{}
	for name, value := range feedConfigs {
		configs[name] = kadm.StringPtr(value)
	}
	// The topic takes a tenant feed's own configuration, so the records are measured against the limit feeds have.
	if _, err := kadm.NewClient(client).CreateTopics(ctx, 1, -1, configs, feed); err != nil {
		t.Fatal(err)
	}
	if err := kafkatest.Led(ctx, client, feed); err != nil {
		t.Fatal(err)
	}
	records, err := largestRecords()
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if err := client.ProduceSync(ctx, &kgo.Record{Topic: feed, Key: []byte(largestKey), Value: record.value}).FirstErr(); err != nil {
			t.Fatalf("%s, %d bytes: %v", record.name, len(record.value), err)
		}
		t.Logf("%s: %d-byte batch", record.name, batchSize(record.value))
	}
}

func TestPoolVCS(t *testing.T) {
	terms := modelTerms()
	terms.VCS = []string{"github.com", "git.example.test:2222"}
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(`"vcs":["github.com","git.example.test:2222"]`)) {
		t.Fatalf("encoded terms %s do not use the vcs member", encoded)
	}
	record, err := DecodeRecord(encoded)
	if err != nil {
		t.Fatal(err)
	}
	state, err := Fold([]Record{record})
	if err != nil || !slices.Equal(state.Pools["pool-a"].VCS, terms.VCS) {
		t.Fatalf("vcs hosts %v, %v; want the terms' own", state.Pools["pool-a"].VCS, err)
	}
	for _, hosts := range [][]string{{"GitHub.com"}, {"github.com", "github.com"}, {"github.com:0"}, {"https://github.com"}, {""}} {
		terms.VCS = hosts
		if err := validateTerms(terms); err == nil || err.Error() != "vcs hosts must be unique lowercase host names, each optionally with :port" {
			t.Errorf("vcs hosts %q: %v", hosts, err)
		}
		if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}); err == nil {
			t.Errorf("vcs hosts %q encoded", hosts)
		}
	}
}

func TestDuplicateAgentRefused(t *testing.T) {
	terms := modelTerms()
	terms.Agents = append(terms.Agents, terms.Agents[0])
	if err := validateTerms(terms); err == nil || err.Error() != "agent agent-a is listed twice" {
		t.Fatalf("duplicate agent: %v", err)
	}
	if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}); err == nil {
		t.Fatal("duplicate agent encoded")
	}
}

func TestPoolModels(t *testing.T) {
	terms := modelTerms()
	terms.Agents[0].Models, terms.Agents[0].DefaultModel = []string{"haiku", "sonnet"}, "haiku"
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	record, err := DecodeRecord(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if agent := record.Terms.Agents[0]; !slices.Equal(agent.Models, []string{"haiku", "sonnet"}) || agent.DefaultModel != "haiku" {
		t.Fatalf("agent terms %+v, want the models and default model encoded", agent)
	}
	required := modelTerms()
	required.Agents[0].Models = []string{"haiku", "sonnet"}
	if err := validateTerms(required); err != nil {
		t.Fatalf("models without a default refused: %v", err)
	}
	for name, edit := range map[string]func(*AgentTerms){
		"default outside the models": func(agent *AgentTerms) { agent.DefaultModel = "opus" },
		"default without models":     func(agent *AgentTerms) { agent.Models = nil },
	} {
		terms := modelTerms()
		terms.Agents[0].Models, terms.Agents[0].DefaultModel = []string{"haiku", "sonnet"}, "haiku"
		edit(&terms.Agents[0])
		if err := validateTerms(terms); err == nil || err.Error() != "an agent's default_model must be one of its models" {
			t.Errorf("%s: %v", name, err)
		}
		if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}); err == nil {
			t.Errorf("%s encoded", name)
		}
	}
}

func TestPoolCredentialTargets(t *testing.T) {
	var terms Terms
	if err := yaml.Unmarshal([]byte(`
agents:
  - name: codex
    credentials:
      - {name: openai-api-key, env: CODEX_API_KEY}
      - {name: github-token, env: GH_TOKEN, required: false}
      - {name: deploy-key, file: id_ed25519}
producer_byte_rate: 1000000
request_percentage: 50
`), &terms); err != nil {
		t.Fatal(err)
	}
	if err := validateTerms(withDefaults(terms)); err != nil {
		t.Fatalf("valid credential targets refused: %v", err)
	}
	if credentials := terms.Agents[0].Credentials; credentials[0].Optional() || !credentials[1].Optional() || credentials[2].Optional() || credentials[2].File != "id_ed25519" {
		t.Fatalf("credentials %+v, want only github-token optional and deploy-key at its file", credentials)
	}
	credential := func(name, env, file string) AgentCredential {
		return AgentCredential{TaskCredential: wire.TaskCredential{Name: name, Env: env, File: file}}
	}
	for name, credentials := range map[string][]AgentCredential{
		"a reserved env target":    {credential("model", "HOME", "")},
		"a reserved WHERRY_ env":   {credential("model", "WHERRY_CREDENTIALS_DIR", "")},
		"an invalid env name":      {credential("model", "MODEL-KEY", "")},
		"a duplicate name":         {credential("model", "MODEL_API_KEY", ""), credential("model", "OTHER_KEY", "")},
		"two on one env target":    {credential("model", "MODEL_API_KEY", ""), credential("other", "MODEL_API_KEY", "")},
		"two on one file target":   {credential("model", "", "key"), credential("other", "", "key")},
		"both env and file":        {credential("model", "MODEL_API_KEY", "key")},
		"neither env nor file":     {credential("model", "", "")},
		"a file outside the rules": {credential("model", "", "../key")},
	} {
		terms := modelTerms()
		terms.Agents[0].Credentials = credentials
		if err := validateTerms(terms); err == nil {
			t.Errorf("accepted %s", name)
		}
		if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1}); err == nil {
			t.Errorf("%s encoded", name)
		}
		if _, err := (&Service{}).PoolApplied(context.Background(), "pool-a", terms, false); err == nil || !strings.Contains(err.Error(), "agent agent-a: credential") {
			t.Errorf("pool apply with %s: %v; want the credential refused before the broker is read", name, err)
		}
	}
}

func TestPoolStorage(t *testing.T) {
	terms := modelTerms()
	terms.Storage = &Storage{Endpoint: "https://s3.example.test:8443", Bucket: "wherry-lab"}
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	record, err := DecodeRecord(encoded)
	if err != nil {
		t.Fatal(err)
	}
	state, err := Fold([]Record{record})
	if err != nil || *state.Pools["pool-a"].Storage != *terms.Storage || state.Pools["pool-a"].Storage.Host() != "s3.example.test:8443" {
		t.Fatalf("storage %+v, %v; want the terms' own", state.Pools["pool-a"].Storage, err)
	}
	for endpoint, host := range map[string]string{
		"https://s3.example.test": "s3.example.test:443", "http://127.0.0.1": "127.0.0.1:80", "http://[::1]": "[::1]:80", "http://[::1]:18080": "[::1]:18080",
	} {
		if got := (Storage{Endpoint: endpoint}).Host(); got != host {
			t.Errorf("host of %s is %s; want %s", endpoint, got, host)
		}
	}
	for _, endpoint := range []string{"https://s3.example.test", "https://127.0.0.1:8443", "http://127.0.0.1:18080", "http://[::1]:18080", "http://127.0.0.1"} {
		terms.Storage = &Storage{Endpoint: endpoint, Bucket: "wherry-lab"}
		if err := validateTerms(terms); err != nil {
			t.Errorf("storage %s: %v", endpoint, err)
		}
	}
	for _, storage := range []Storage{
		{Endpoint: "http://s3.example.test", Bucket: "wherry-lab"},
		{Endpoint: "http://localhost", Bucket: "wherry-lab"},
		{Endpoint: "http://localhost:18080", Bucket: "wherry-lab"},
		{Endpoint: "http://10.0.0.1", Bucket: "wherry-lab"},
		{Endpoint: "http://127.0.0.1.nip.io", Bucket: "wherry-lab"},
		{Endpoint: "http://127.0.0.2", Bucket: "wherry-lab"},
		{Endpoint: "http://127.0.0.1:", Bucket: "wherry-lab"},
		{Endpoint: "http://127.0.0.1:0", Bucket: "wherry-lab"},
		{Endpoint: "http://127.0.0.1/path", Bucket: "wherry-lab"},
		{Endpoint: "http://[::1]/path", Bucket: "wherry-lab"},
		{Endpoint: "http://user@127.0.0.1", Bucket: "wherry-lab"},
		{Endpoint: "http://[::1]:x", Bucket: "wherry-lab"},
		{Endpoint: "http://0177.0.0.1", Bucket: "wherry-lab"},
		{Endpoint: "http://127.1", Bucket: "wherry-lab"},
		{Endpoint: "http://[::ffff:127.0.0.1]", Bucket: "wherry-lab"},
		{Endpoint: "http://[::1%25lo0]", Bucket: "wherry-lab"},
		{Endpoint: "HTTP://127.0.0.1", Bucket: "wherry-lab"},
		{Endpoint: "https://[::1]:18080", Bucket: "wherry-lab"},
		{Endpoint: "https://s3.example.test/path", Bucket: "wherry-lab"},
		{Endpoint: "https://S3.example.test", Bucket: "wherry-lab"},
		{Endpoint: "https://user@s3.example.test", Bucket: "wherry-lab"},
		{Endpoint: "https://s3.example.test:0", Bucket: "wherry-lab"},
		{Endpoint: "https://s3.example.test?x=1", Bucket: "wherry-lab"},
		{Endpoint: "https://s3.example.test", Bucket: "Wherry"},
		{Endpoint: "https://s3.example.test", Bucket: "ab"},
		{Endpoint: "https://s3.example.test", Bucket: "a..b"},
		{Endpoint: "https://s3.example.test", Bucket: "wherry/lab"},
	} {
		terms.Storage = &storage
		if err := validateTerms(terms); err == nil {
			t.Errorf("storage %+v validated", storage)
		}
	}
}

// A pool's limits must carry a result returning every output through S3, which lists each one's key.
func TestLargestResultReturnsS3OutputsAtTheirBounds(t *testing.T) {
	feed, err := largestRecords()
	if err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(feed, func(record feedRecord) bool { return record.name == "a result returning S3 outputs" })
	if index < 0 {
		t.Fatal("no largest result returning S3 outputs")
	}
	payload, err := base64.RawURLEncoding.DecodeString(string(bytes.Split(feed[index].value, []byte("."))[1]))
	if err != nil {
		t.Fatal(err)
	}
	var result wire.Result
	if err := json.Unmarshal(payload, &result); err != nil {
		t.Fatal(err)
	}
	var metadata wire.ResultMetadata
	if err := json.Unmarshal(result.Task.Metadata, &metadata); err != nil {
		t.Fatal(err)
	}
	if len(metadata.S3Outputs) != wire.MaxOutputs || len(metadata.S3Outputs[0].Name) != 512 ||
		metadata.S3Outputs[0].Key != wire.S3OutputKey(strings.Repeat("n", 32), result.Wherry.Run, metadata.S3Outputs[0].Name) {
		t.Fatalf("largest result lists %d S3 outputs; want %d at their bounds", len(metadata.S3Outputs), wire.MaxOutputs)
	}
}

func TestSingleAnswerTermsDefault(t *testing.T) {
	terms := Terms{Agents: []AgentTerms{{Name: "agent-a", Models: []string{"m1"}}}, ProducerByteRate: 1000000, RequestPercentage: 50}
	encoded, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &terms, AtMS: 1})
	if err != nil {
		t.Fatal(err)
	}
	record, err := DecodeRecord(encoded)
	if err != nil {
		t.Fatalf("a pool record leaving out single-answer terms: %v", err)
	}
	state, err := Fold([]Record{record})
	if err != nil {
		t.Fatal(err)
	}
	got := state.Pools["pool-a"]
	if got.DefaultAgent != "agent-a" || got.Agents[0].DefaultModel != "m1" || got.DeliveryLimit != DefaultDeliveryLimit || got.LockDurationMS != DefaultLockDurationMS {
		t.Fatalf("terms %#v, want the one agent and model, delivery limit 5 and a 15s lock", got)
	}
	if terms.Agents[0].DefaultModel != "" {
		t.Fatal("folding wrote the default into the record's terms")
	}
	two := terms
	two.Agents = []AgentTerms{{Name: "agent-a"}, {Name: "agent-b"}}
	if _, err := EncodeRecord(Record{Kind: "pool", Pool: "pool-a", Terms: &two, AtMS: 1}); err == nil {
		t.Fatal("two agents without a default agent encoded")
	}
}

// A progress topic is created compacted, and one created before converges on the next pool apply.
func TestProgressTopicIsCompactedOnNewAndExistingTopics(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	topic := ReceiverProgressTopic("receiver-a")
	var mu sync.Mutex
	created := map[string]string{}
	cluster.ControlKey(int16(kmsg.CreateTopics), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		for _, requested := range request.(*kmsg.CreateTopicsRequest).Topics {
			if requested.Topic == topic {
				for _, config := range requested.Configs {
					created[config.Name] = *config.Value
				}
			}
		}
		return nil, nil, false
	})
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if err := service.ReceiverAdd(ctx, modelConfig("receiver-a", "pool-a"), service.Broker, filepath.Join(t.TempDir(), "bundle.yaml")); err != nil {
		t.Fatal(err)
	}
	retention, err := poolRetention(withDefaults(modelTerms()))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"cleanup.policy": "compact,delete", "message.timestamp.type": "LogAppendTime", "retention.ms": strconv.FormatInt(retention.tasks, 10), "segment.ms": "3600000", "max.compaction.lag.ms": "3600000"}
	mu.Lock()
	if !reflect.DeepEqual(created, want) {
		t.Errorf("created %s with %v, want %v", topic, created, want)
	}
	mu.Unlock()
	configs := func() map[string]string {
		t.Helper()
		got := map[string]string{}
		for name := range want {
			values, err := service.topicConfigs(ctx, name, topic)
			if err != nil {
				t.Fatal(err)
			}
			got[name] = values[topic]
		}
		return got
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("new %s configs %v, want %v", topic, got, want)
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check of a new progress topic: %v", err)
	}
	setTopicConfig(t, service, topic, "cleanup.policy", "delete")
	setTopicConfig(t, service, topic, "segment.ms", "604800000")
	setTopicRetention(t, service, topic, 60000)
	if err := service.Check(ctx); err == nil || !strings.Contains(err.Error(), topic) {
		t.Fatalf("check of a progress topic below the pool's retention: %v", err)
	}
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("existing %s configs %v, want %v", topic, got, want)
	}
}

// A pool's receivers topic is created compacted with one partition by pool apply before the pool's record is appended,
// on a new pool and on an update; a re-apply with the same terms restores its configs and creates it again when missing.
func TestPoolReceiversTopicIsCompactedOnNewAndExistingPools(t *testing.T) {
	cluster, service, closeFixture := kfakeService(t)
	defer closeFixture()
	ctx := context.Background()
	topic := PoolReceiversTopic("pool-a")
	// kfake still lists a deleted topic; describing its configs does not.
	exists := func() bool {
		resources, err := kadm.NewClient(service.Operator).DescribeTopicConfigs(ctx, topic)
		if err != nil {
			t.Fatal(err)
		}
		return len(resources) == 1 && resources[0].Err == nil
	}
	var appends []bool
	appended = func(record Record) {
		if record.Kind == "pool" {
			appends = append(appends, exists())
		}
	}
	t.Cleanup(func() { appended = func(Record) {} })
	var mu sync.Mutex
	created := map[string]string{}
	cluster.ControlKey(int16(kmsg.CreateTopics), func(request kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		for _, requested := range request.(*kmsg.CreateTopicsRequest).Topics {
			if requested.Topic == topic {
				for _, config := range requested.Configs {
					created[config.Name] = *config.Value
				}
			}
		}
		return nil, nil, false
	})
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(appends, []bool{true}) {
		t.Fatalf("%s existed at the new pool's record: %v, want [true]", topic, appends)
	}
	want := map[string]string{"cleanup.policy": "compact,delete", "message.timestamp.type": "LogAppendTime", "retention.ms": "604800000", "segment.ms": "3600000", "max.compaction.lag.ms": "3600000"}
	mu.Lock()
	if !reflect.DeepEqual(created, want) {
		t.Errorf("created %s with %v, want %v", topic, created, want)
	}
	mu.Unlock()
	configs := func() map[string]string {
		t.Helper()
		got := map[string]string{}
		for name := range want {
			values, err := service.topicConfigs(ctx, name, topic)
			if err != nil {
				t.Fatal(err)
			}
			got[name] = values[topic]
		}
		return got
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("new %s configs %v, want %v", topic, got, want)
	}
	if err := service.onePartition(ctx, false, topic); err != nil {
		t.Fatal(err)
	}
	if err := service.Check(ctx); err != nil {
		t.Fatalf("check of a new pool: %v", err)
	}
	setTopicConfig(t, service, topic, "cleanup.policy", "delete")
	setTopicConfig(t, service, topic, "segment.ms", "604800000")
	if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
		t.Fatal(err)
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("existing %s configs %v, want %v", topic, got, want)
	}
	deleteTopic := func() {
		t.Helper()
		responses, err := kadm.NewClient(service.Operator).DeleteTopics(ctx, topic)
		if err == nil {
			err = responses.Error()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	deleteTopic()
	raised := modelTerms()
	raised.StartByLimitMS = Millis((10 * 24 * time.Hour).Milliseconds())
	if _, err := service.PoolApplied(ctx, "pool-a", raised, false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(appends, []bool{true, true}) {
		t.Fatalf("%s existed at the pool's records: %v, want [true true]", topic, appends)
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s configs after an update %v, want %v", topic, got, want)
	}
	deleteTopic()
	if _, err := service.PoolApplied(ctx, "pool-a", raised, false); err != nil {
		t.Fatal(err)
	}
	if len(appends) != 2 {
		t.Fatalf("a same-terms re-apply appended a pool record: %v", appends)
	}
	if !exists() {
		t.Fatalf("%s missing after a same-terms re-apply", topic)
	}
	if got := configs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("%s configs after a same-terms re-apply %v, want %v", topic, got, want)
	}
}

// A change to any record's shape or bounds changes its signed size, which checkLimits holds as a constant.
func TestFeedRecordsArePinned(t *testing.T) {
	records, err := largestRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != len(feedRecords) {
		t.Fatalf("%d largest records, %d pinned", len(records), len(feedRecords))
	}
	for i, record := range records {
		if pinned := feedRecords[i]; pinned.name != record.name || pinned.batch != batchSize(record.value) {
			t.Errorf("%s is a %d-byte batch; pinned %+v", record.name, batchSize(record.value), pinned)
		}
	}
}

// largestKey is the longest run ID, which keys submissions and output chunks.
var largestKey = strings.Repeat("r", 63)

// batchSize is the size of a record batch holding value alone under largestKey: a v2 batch's 61-byte header and at
// most 36 bytes of one record's varint framing.
func batchSize(value []byte) int64 {
	return int64(61 + 36 + len(largestKey) + len(value))
}

// feedRecord is a receiver record at its largest, as a refusal names it.
type feedRecord struct {
	name  string
	value []byte
}

// largestRecords signs, with a throwaway key, the largest bounded records a receiver writes to a feed. Fields with no
// bound are left empty.
func largestRecords() ([]feedRecord, error) {
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		return nil, err
	}
	name, run, hash := strings.Repeat("n", 32), largestKey, strings.Repeat("0", 64)
	pointers := make([]wire.Part, wire.MaxParts)
	pointer, _ := json.Marshal(wire.Reference{SHA256: hash, Size: math.MaxInt64, Unstored: wire.UnstoredInput}) // strings and an integer always encode
	for i := range pointers {
		pointers[i] = wire.Part{Data: pointer, Filename: fmt.Sprintf("%0255d", i), MediaType: wire.ReferenceMediaType}
	}
	message := wire.Message{MessageID: "msg-" + strings.Repeat("0", 32), ContextID: run, TaskID: run, Role: wire.RoleUser, Extensions: []string{wire.ExtensionURI}, ReferenceTaskIDs: []string{run}}
	binding := wire.ReceiverBinding{Receiver: name, Tenant: name, Pool: name, Run: run, Attempt: math.MaxInt64}
	outputName := strings.Repeat("a/", 255) + "aa"
	// A result lists at most 256 collected entries and the expected outputs missing among them. An S3 output is an
	// expected one, listed with its key, so a result returning 256 of them misses none.
	// A reply over wire.MaxText adds its entry to either result.
	// Each output a result returns is also a reference artifact, which A2A requires named uniquely within the task.
	reply := &wire.ReturnedReply{SHA256: hash, Size: math.MaxInt64, Cut: true}
	job := strings.Repeat("j", wire.MaxJobName)
	metadata, s3Metadata := wire.ResultMetadata{ReceiverID: name, Pool: name, Profile: name, Job: job, Reply: reply}, wire.ResultMetadata{ReceiverID: name, Pool: name, Profile: name, Job: job, Reply: reply}
	reference := func(id, name string, data []byte) wire.Artifact {
		return wire.Artifact{ArtifactID: id, Name: name, Parts: []wire.Part{{Data: data, MediaType: wire.ReferenceMediaType}}, Extensions: []string{wire.ExtensionURI}}
	}
	streamed, _ := json.Marshal(wire.StreamedReference{SHA256: hash, Size: math.MaxInt64}) // a string and an integer always encode
	var references []wire.Artifact
	for i := range wire.MaxOutputs {
		returned := fmt.Sprintf("%s%02x", outputName[:len(outputName)-2], i)
		metadata.Outputs = append(metadata.Outputs, wire.ReturnedOutput{Name: returned, SHA256: hash, Size: math.MaxInt64})
		metadata.NotReturned = append(metadata.NotReturned, wire.UnreturnedOutput{Name: outputName, Size: math.MaxInt64, Reason: "rejected: size changed while read"})
		s3Metadata.S3Outputs = append(s3Metadata.S3Outputs, wire.ReturnedOutput{Name: outputName, SHA256: hash, Size: math.MaxInt64, Key: wire.S3OutputKey(name, run, outputName)})
		references = append(references, reference(returned, returned, streamed))
	}
	// The reply chunks and the transcript are references in either result.
	ended := []wire.Artifact{reference(wire.ReplyArtifact, "", streamed), reference(wire.TranscriptArtifact, "", []byte("{}"))}
	encodedMetadata, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	encodedS3Metadata, err := json.Marshal(s3Metadata)
	if err != nil {
		return nil, err
	}
	history := message
	history.Parts = pointers
	result := func(metadata []byte, references []wire.Artifact) *wire.Result {
		return &wire.Result{
			Task: wire.Task{
				ID: run, ContextID: run, History: []wire.Message{history}, Metadata: metadata,
				Status: wire.TaskStatus{State: wire.TaskStateFailed, Timestamp: "2006-01-02T15:04:05.000Z", Message: &wire.Message{
					MessageID: "msg-" + strings.Repeat("0", 32), Role: wire.RoleAgent, Extensions: []string{wire.ExtensionURI}, Parts: []wire.Part{
						{Raw: make(wire.StdBytes, wire.MaxText), MediaType: "text/plain"}, {Data: []byte(`{"credential":"` + name + `"}`), MediaType: "application/json"},
					},
				}},
				Artifacts: append([]wire.Artifact{{ArtifactID: wire.ResultArtifact, Parts: []wire.Part{{Raw: make(wire.StdBytes, wire.MaxText), MediaType: "text/plain"}}, Extensions: []string{wire.ExtensionURI}}}, references...),
			},
			Wherry: wire.ResultBinding{ReceiverBinding: binding, TaskHash: hash},
		}
	}
	records := []struct {
		name  string
		value wire.Record
	}{
		{"an output chunk", &wire.Output{
			ArtifactUpdate: wire.TaskArtifactUpdateEvent{
				TaskID: run, ContextID: run, Append: true, LastChunk: true, Metadata: []byte(`{"index":9223372036854775807}`),
				Artifact: wire.Artifact{ArtifactID: outputName, Name: outputName, Parts: []wire.Part{{Raw: make(wire.StdBytes, wire.OutputChunk), Filename: "aa", MediaType: wire.OutputMediaType}}, Extensions: []string{wire.ExtensionURI}},
			},
			Wherry: wire.ResultBinding{ReceiverBinding: binding, TaskHash: hash},
		}},
		// Receiver texts are names and fixed words, which JSON does not escape; an agent's text that it would travels raw.
		{"a result", result(encodedMetadata, append(references, ended...))},
		{"a result returning S3 outputs", result(encodedS3Metadata, ended)},
		{"a transcript chunk", &wire.Chunk{
			ArtifactUpdate: wire.TaskArtifactUpdateEvent{
				TaskID: run, ContextID: run, Append: true, LastChunk: true,
				Artifact: wire.Artifact{ArtifactID: "transcript", Parts: []wire.Part{{Raw: make(wire.StdBytes, wire.MaxLine), MediaType: "application/x-ndjson"}}, Extensions: []string{wire.ExtensionURI}},
			},
			Wherry: wire.ChunkBinding{ReceiverBinding: binding, TaskHash: hash, Seq: math.MaxInt64},
		}},
	}
	feed := make([]feedRecord, len(records))
	for i, record := range records {
		value, err := wire.SignRecord(record.value, key)
		if err != nil {
			return nil, fmt.Errorf("sign %s: %w", record.name, err)
		}
		feed[i] = feedRecord{record.name, value}
	}
	return feed, nil
}

// A broker a tenant's new feeds have not reached describes them UNKNOWN_TOPIC_OR_PARTITION; TenantAdd waits up to
// topicWait for every broker's metadata to carry them, then up to topicWait for their configs, and past it reports the
// describe's failure.
func TestTenantAddWaitsForItsFeedsToReachEveryBroker(t *testing.T) {
	for _, test := range []struct {
		name   string
		misses int32
		want   string
	}{
		{"reached after one miss", 1, ""},
		{"never reached", -1, "configure topics wherry.tenant.tenant-a, wherry.tenant.tenant-a.transcript: describe topic wherry.tenant.tenant-a: UNKNOWN_TOPIC_OR_PARTITION"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cluster, service, closeFixture := kfakeService(t)
			defer closeFixture()
			ctx, cancel := context.WithTimeout(context.Background(), 3*topicWait)
			defer cancel()
			if _, err := service.PoolApplied(ctx, "pool-a", modelTerms(), false); err != nil {
				t.Fatal(err)
			}
			feed := func(topic string) bool {
				return topic == TenantTopic("tenant-a") || topic == TenantTranscriptTopic("tenant-a")
			}
			var misses atomic.Int32
			var reached atomic.Bool
			cluster.ControlKey(int16(kmsg.Metadata), func(request kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				metadata := request.(*kmsg.MetadataRequest)
				if !slices.ContainsFunc(metadata.Topics, func(topic kmsg.MetadataRequestTopic) bool { return topic.Topic != nil && feed(*topic.Topic) }) {
					return nil, nil, false
				}
				if test.misses >= 0 && misses.Add(1) > test.misses {
					reached.Store(true)
					return nil, nil, false
				}
				response := metadata.ResponseKind().(*kmsg.MetadataResponse)
				for _, topic := range metadata.Topics {
					missing := kmsg.NewMetadataResponseTopic()
					missing.Topic = topic.Topic
					missing.ErrorCode = kerr.UnknownTopicOrPartition.Code
					response.Topics = append(response.Topics, missing)
				}
				return response, nil, true
			})
			cluster.ControlKey(int16(kmsg.DescribeConfigs), func(request kmsg.Request) (kmsg.Response, error, bool) {
				cluster.KeepControl()
				describe := request.(*kmsg.DescribeConfigsRequest)
				if reached.Load() || !slices.ContainsFunc(describe.Resources, func(resource kmsg.DescribeConfigsRequestResource) bool { return feed(resource.ResourceName) }) {
					return nil, nil, false
				}
				response := describe.ResponseKind().(*kmsg.DescribeConfigsResponse)
				for _, resource := range describe.Resources {
					described := kmsg.NewDescribeConfigsResponseResource()
					described.ResourceType = resource.ResourceType
					described.ResourceName = resource.ResourceName
					if feed(resource.ResourceName) {
						described.ErrorCode = kerr.UnknownTopicOrPartition.Code
					}
					response.Resources = append(response.Resources, described)
				}
				return response, nil, true
			})
			start := time.Now()
			err := entitleFixture(t, service, ctx, "tenant-a", "pool-a")
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.HasPrefix(err.Error(), test.want) || time.Since(start) < topicWait) {
				t.Fatalf("tenant add = %v after %v; want %q", err, time.Since(start), test.want)
			}
		})
	}
}
