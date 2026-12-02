package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/credential"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/signed"
	"github.com/benemon/wherry/internal/trust"
	"github.com/benemon/wherry/internal/wire"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"gopkg.in/yaml.v3"
)

func TestParseSelectorForms(t *testing.T) {
	got, err := parseRequirements("runtime=exec|podman,example.com/segment!=batch|test,gpu,!spot")
	if err != nil {
		t.Fatal(err)
	}
	want := []wire.Requirement{
		{Key: "runtime", Operator: wire.OpIn, Values: []string{"exec", "podman"}},
		{Key: "example.com/segment", Operator: wire.OpNotIn, Values: []string{"batch", "test"}},
		{Key: "gpu", Operator: wire.OpExists},
		{Key: "spot", Operator: wire.OpDoesNotExist},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
	if got, err := parseRequirements(""); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty selector %#v, %v; want an empty selector", got, err)
	}
}

func TestParseSelectorRejectsInvalidInput(t *testing.T) {
	for _, value := range []string{
		"runtime=exec,runtime=podman", "runtime=exec,runtime!=podman", "gpu,!gpu",
		"runtime=", "runtime!=", "=exec", "!=exec", "!", "runtime=exec||podman", "runtime=exec|exec", "runtime==exec",
		"!gpu=a100", "wherry.io/owner=x", "a,,b", "runtime=exec,",
	} {
		if got, err := parseRequirements(value); err == nil {
			t.Errorf("accepted %q as %#v", value, got)
		}
	}
}

const credentialText = "s3cr3t-model-credential"

// bus is a kfake cluster provisioned through operator.Service: pool-a with receiver-a live in it, and host-a of
// tenant-a entitled to it with its key registered.
type bus struct {
	cluster *kfake.Cluster
	ca      string
	// caCert is the host configuration's ca_cert on a TLS bus: the broker's CA and, with storage, the store's.
	caCert      string
	keyFile     string
	ctx         context.Context
	service     *operator.Service
	client      *busclient.Host
	hostBundle  string
	hostKey     ed25519.PrivateKey
	stateDir    string
	credentials map[string]credential.Source
	git         []busclient.GitCredential
	receiverKey ed25519.PrivateKey
	receiver    *kgo.Client
	// logs holds what the bus's hosts log.
	logs *syncBuffer
}

func newBus(t *testing.T) *bus { return newBusStorage(t, nil) }

func newBusStorage(t *testing.T, storage *s3Store) *bus {
	t.Helper()
	var cluster *kfake.Cluster
	var ca string
	if storage != nil {
		cluster, ca = tlsCluster(t, kfake.Superuser("PLAIN", "wherry.operator", "operator-password"))
	} else {
		cluster = kfake.MustCluster(kfake.EnableSASL(), kfake.EnableACLs(), kfake.Superuser("SCRAM-SHA-512", "admin", "password"), kfake.Superuser("PLAIN", "wherry.operator", "operator-password"))
	}
	t.Cleanup(cluster.Close)
	if err := cluster.CreateTopic(operator.OperatorTopic, 1, nil); err != nil {
		t.Fatal(err)
	}
	var tlsOpts []kgo.Opt
	if ca != "" {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM([]byte(ca))
		tlsOpts = append(tlsOpts, kgo.DialTLSConfig(&tls.Config{RootCAs: roots}))
	}
	rootOpts := append(tlsOpts, kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.SASL(scram.Auth{User: "admin", Pass: "password"}.AsSha512Mechanism()))
	root, err := kgo.NewClient(rootOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(root.Close)
	operatorOpts := append(tlsOpts, kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.SASL(plain.Auth{User: "wherry.operator", Pass: "operator-password"}.AsMechanism()), kgo.FetchMaxWait(10*time.Millisecond))
	operatorClient, err := kgo.NewClient(operatorOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operatorClient.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	b := &bus{cluster: cluster, ca: ca, ctx: ctx, service: &operator.Service{Operator: operatorClient, Broker: cluster.ListenAddrs()[0], DeliveryCeiling: 10, LockCeilingMS: 60000}, stateDir: t.TempDir(), logs: &syncBuffer{}}
	if storage != nil {
		// The host's configuration trusts the broker's CA and the store's through one ca_cert.
		b.caCert = caCert(storage.ca)
	}
	optional := false
	terms := operator.Terms{Agents: []operator.AgentTerms{{Name: "claude", Credentials: []operator.AgentCredential{
		{TaskCredential: wire.TaskCredential{Name: "model", Env: "MODEL_API_KEY"}},
		{TaskCredential: wire.TaskCredential{Name: "github-token", Env: "GH_TOKEN"}, Description: "GitHub token for gh", Required: &optional},
	}}}, DefaultAgent: "claude", DeliveryLimit: 3, LockDurationMS: 15000, ProducerByteRate: 1 << 20, RequestPercentage: 50,
		VCS: []string{"git.example.test"}}
	if storage != nil {
		terms.Storage = &operator.Storage{Endpoint: storage.endpoint, Bucket: s3Bucket}
		b.service.Storage = func(string) (operator.StorageKeys, error) { return storage.keys, nil }
	}
	if _, err := b.service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	if err := b.service.TenantAdd(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := b.service.TenantPoolAdd(ctx, "tenant-a", "pool-a"); err != nil {
		t.Fatal(err)
	}
	b.hostBundle = filepath.Join(t.TempDir(), "host.yaml")
	if err := b.service.HostAdd(ctx, "tenant-a", "host-a", b.hostBundle); err != nil {
		t.Fatal(err)
	}
	receiverBundle := filepath.Join(t.TempDir(), "receiver.yaml")
	config := operator.ReceiverConfig{Receiver: "receiver-a", Pool: "pool-a", Profiles: []operator.ProfileSettings{{Name: "lab", Plugin: "nomad", Agent: "claude", Labels: map[string]string{"runtime": "exec"}}},
		PluginSHA256: map[string]string{"nomad": fakeSHA256}}
	if err := b.service.ReceiverAdd(ctx, config, b.service.Broker, receiverBundle); err != nil {
		t.Fatal(err)
	}
	model := filepath.Join(t.TempDir(), "model")
	if err := os.WriteFile(model, []byte(credentialText), 0o600); err != nil {
		t.Fatal(err)
	}
	b.credentials = map[string]credential.Source{"model": {File: model}}
	b.keyFile = filepath.Join(t.TempDir(), "host.key")
	if b.hostKey, err = trust.GenerateSigningKeyFile(b.keyFile); err != nil {
		t.Fatal(err)
	}
	if b.client, err = b.connect(t)(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.client.Close)
	if _, err := b.client.Register(ctx); err != nil {
		t.Fatal(err)
	}
	b.receiver, _ = b.kafka(t, receiverBundle)
	t.Cleanup(b.receiver.Close)
	if _, b.receiverKey, err = ed25519.GenerateKey(rand.Reader); err != nil {
		t.Fatal(err)
	}
	registration, err := signed.RegisterKey("receiver-a", b.receiverKey)
	if err != nil {
		t.Fatal(err)
	}
	b.produce(t, operator.ReceiverTopic("receiver-a"), "receiver-a", registration)
	b.produce(t, operator.PoolReceiversTopic("pool-a"), "receiver-a", b.sign(t, &wire.Advertisement{Receiver: "receiver-a", Pool: "pool-a",
		Offers: []wire.Offer{{Profile: "lab", Agent: "claude", InlineLimit: 49152}}, Capacity: 1, AtMS: time.Now().UnixMilli()}))
	publishSnapshot(t, ctx, b.receiver, "pool-a", "receiver-a", b.receiverKey)
	return b
}

// publishSnapshot publishes, as receiver, a snapshot naming it pool's custodian under a fresh key; newBus runs no
// receiver to publish one.
func publishSnapshot(t *testing.T, ctx context.Context, kafka *kgo.Client, pool, receiver string, key ed25519.PrivateKey) {
	t.Helper()
	poolKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := wire.SignRecord(&wire.Snapshot{Pool: pool, Custodian: receiver, Reason: "bootstrap",
		Current: wire.PoolKey{KeyID: signed.KeyThumbprint(&poolKey.PublicKey), Key: jose.JSONWebKey{Key: &poolKey.PublicKey}}}, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := kafka.ProduceSync(ctx, &kgo.Record{Topic: operator.CustodianTopic(pool), Key: []byte(wire.CustodianKey), Value: encoded}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// kafka opens a plain client as the principal of the bundle at path.
func (b *bus) kafka(t *testing.T, path string) (*kgo.Client, string) {
	t.Helper()
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var bundle operator.Bundle
	if err := yaml.Unmarshal(encoded, &bundle); err != nil {
		t.Fatal(err)
	}
	var extra []kgo.Opt
	if b.ca != "" {
		roots := x509.NewCertPool()
		roots.AppendCertsFromPEM([]byte(b.ca))
		extra = append(extra, kgo.DialTLSConfig(&tls.Config{RootCAs: roots}))
	}
	opts := append(extra, kgo.SeedBrokers(b.service.Broker), kgo.SASL(scram.Auth{User: bundle.Principal, Pass: bundle.Password}.AsSha512Mechanism()),
		kgo.FetchMaxWait(10*time.Millisecond), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	kafka, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return kafka, bundle.Principal
}

// connect opens a host per call as Connect does, over the plaintext kfake listener.
func (b *bus) connect(t *testing.T) func() (*busclient.Host, error) {
	kafka, principal := b.kafka(t, b.hostBundle)
	kafka.Close()
	return func() (*busclient.Host, error) {
		if b.ca != "" {
			return busclient.Connect(busclient.Config{Bundle: b.hostBundle, HostKey: b.keyFile, StateDir: b.stateDir, CACert: b.caCert, Credentials: b.credentials, Git: b.git}, log.New(b.logs, "", 0))
		}
		encoded, _ := os.ReadFile(b.hostBundle)
		var bundle operator.Bundle
		if err := yaml.Unmarshal(encoded, &bundle); err != nil {
			return nil, err
		}
		kafka, err := kgo.NewClient(kgo.SeedBrokers(b.service.Broker), kgo.SASL(scram.Auth{User: bundle.Principal, Pass: bundle.Password}.AsSha512Mechanism()),
			kgo.FetchMaxWait(10*time.Millisecond), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
		if err != nil {
			return nil, err
		}
		return busclient.NewHost(kafka, b.hostKey, principal, b.stateDir, b.credentials, b.git, log.New(b.logs, "", 0))
	}
}

func (b *bus) produce(t *testing.T, topic, key string, value []byte) {
	t.Helper()
	if err := b.receiver.ProduceSync(b.ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: value}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func (b *bus) sign(t *testing.T, record wire.Record) []byte {
	t.Helper()
	encoded, err := wire.SignRecord(record, b.receiverKey)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

type task struct {
	submission wire.Submission
	hash       string
	topic      string
	offset     int64
}

// tasks reads and authorises runID's turns from pool-a's task topic as receiver-a does.
func (b *bus) tasks(t *testing.T, runID string) []task {
	t.Helper()
	state, err := operator.Load(b.ctx, b.receiver)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := operator.ReadKeys(b.ctx, b.receiver, operator.HostKeyTopics(state, "pool-a"))
	if err != nil {
		t.Fatal(err)
	}
	records, err := readTasks(b.ctx, b.receiver, "pool-a")
	if err != nil {
		t.Fatal(err)
	}
	var tasks []task
	for _, record := range records {
		submission, err := operator.AuthorizeSubmission(state, keys, record.Value, "pool-a")
		if err != nil {
			t.Fatal(err)
		}
		if submission.Wherry.Run == runID {
			sum := sha256.Sum256(record.Value)
			tasks = append(tasks, task{submission, hex.EncodeToString(sum[:]), record.Topic, record.Offset})
		}
	}
	return tasks
}

func (b *bus) binding(task task) wire.ReceiverBinding {
	return wire.ReceiverBinding{Receiver: "receiver-a", Tenant: "tenant-a", Pool: "pool-a", Run: task.submission.Wherry.Run, Attempt: 1}
}

func (b *bus) echo(t *testing.T, task task) []byte {
	binding := task.submission.Wherry
	return b.sign(t, &wire.Echo{Receiver: "receiver-a", Tenant: "tenant-a", Host: binding.Host, Pool: "pool-a", Run: binding.Run, RunNonce: binding.RunNonce, Placement: binding.Placement,
		TaskHash: task.hash, MessageID: task.submission.Message.MessageID})
}

func (b *bus) status(t *testing.T, task task, eventID, kind string, status wire.TaskStatus) []byte {
	run := task.submission.Wherry.Run
	value := &wire.RunStatus{StatusUpdate: wire.TaskStatusUpdateEvent{TaskID: run, ContextID: run, Status: status},
		Wherry: wire.StatusBinding{ReceiverBinding: b.binding(task), EventID: eventID, Kind: kind, TaskHash: task.hash}}
	if kind == "claimed" {
		value.Wherry.TaskTopic, value.Wherry.TaskOffset = task.topic, &task.offset
	}
	return b.sign(t, value)
}

func (b *bus) result(t *testing.T, task task, parts []wire.Part) []byte {
	run := task.submission.Wherry.Run
	status := now(wire.TaskStateCompleted)
	status.Message = &wire.Message{MessageID: "msg-status", Role: wire.RoleAgent, Parts: parts, Extensions: []string{wire.ExtensionURI}}
	return b.sign(t, &wire.Result{Task: wire.Task{ID: run, ContextID: run, History: []wire.Message{task.submission.Message}, Status: status,
		Artifacts: []wire.Artifact{{ArtifactID: "result", Parts: parts, Extensions: []string{wire.ExtensionURI}}}},
		Wherry: wire.ResultBinding{ReceiverBinding: b.binding(task), TaskHash: task.hash}})
}

func now(state wire.TaskState) wire.TaskStatus {
	return wire.TaskStatus{State: state, Timestamp: time.Now().UTC().Format("2006-01-02T15:04:05.000Z")}
}

// feed commits records in one transaction, as receiver-a does: chunks and outputs to tenant-a's transcript topic, the
// others to its feed.
func (b *bus) feed(t *testing.T, runID string, values ...[]byte) {
	t.Helper()
	producer, err := kgo.NewClient(append(b.receiver.Opts(), kgo.TransactionalID(operator.TransactionalPrefix("pool-a")+runID))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		topic := operator.TenantTopic("tenant-a")
		if jws, err := jose.ParseSignedCompact(string(value), []jose.SignatureAlgorithm{jose.EdDSA}); err == nil {
			if typ := jws.Signatures[0].Protected.ExtraHeaders[jose.HeaderType]; typ == wire.ChunkType || typ == wire.OutputType {
				topic = operator.TenantTranscriptTopic("tenant-a")
			}
		}
		if err := producer.ProduceSync(b.ctx, &kgo.Record{Topic: topic, Key: []byte(runID), Value: value}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	if err := producer.EndTransaction(b.ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
}

// admitted submits a task and writes its echo and claimed status, as receiver-a's admission does.
func (b *bus) admitted(t *testing.T) task {
	t.Helper()
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	admitted := b.tasks(t, submitted.RunID)[0]
	b.feed(t, submitted.RunID, b.echo(t, admitted), b.status(t, admitted, "claimed-1", "claimed", now(wire.TaskStateWorking)))
	return admitted
}

// keyValues is the rows of text's first Key/Value block, by key.
func keyValues(text string) map[string]string {
	rows := map[string]string{}
	_, block, _ := strings.Cut(text, "\n---")
	_, block, _ = strings.Cut(block, "\n")
	for _, line := range strings.Split(block, "\n") {
		key, value, ok := strings.Cut(line, " ")
		if !ok || key == "" {
			break
		}
		rows[key] = strings.TrimSpace(value)
	}
	return rows
}

// replyText is the reply result prints last, after its Key/Value block and a blank line.
func replyText(text string) string {
	_, reply, _ := strings.Cut(text, "\n\n")
	return reply
}

// tableRow is the fields of text's line whose first field is first, nil without one.
func tableRow(text, first string) []string {
	for _, line := range strings.Split(text, "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && fields[0] == first {
			return fields
		}
	}
	return nil
}

func TestReceiversJSONOutputShape(t *testing.T) {
	b := newBus(t)
	silent := operator.ReceiverConfig{Receiver: "receiver-b", Pool: "pool-a", Profiles: []operator.ProfileSettings{{Name: "lab", Plugin: "nomad", Agent: "claude"}}, PluginSHA256: map[string]string{"nomad": fakeSHA256}}
	if err := b.service.ReceiverAdd(b.ctx, silent, b.service.Broker, filepath.Join(t.TempDir(), "receiver.yaml")); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if err := runReceivers(b.ctx, b.client, []string{"--format", "json"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %s", stderr.String())
	}
	var listed struct {
		Receivers []map[string]any `json:"receivers"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	rows := listed.Receivers
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}
	keys := make([]string, 0, len(rows[0]))
	for key := range rows[0] {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	wantKeys := []string{"capacity", "in_flight", "last_advertised", "pool", "profiles", "receiver", "status"}
	if !reflect.DeepEqual(keys, wantKeys) {
		t.Fatalf("got JSON fields %v, want %v", keys, wantKeys)
	}
	if advertised, err := time.Parse(time.RFC3339, rows[0]["last_advertised"].(string)); err != nil || time.Since(advertised) > time.Minute {
		t.Fatalf("last_advertised %v, %v; want the RFC 3339 time of the live receiver's advertisement", rows[0]["last_advertised"], err)
	}
	if _, ok := rows[1]["last_advertised"]; ok || rows[1]["receiver"] != "receiver-b" || rows[1]["status"] != "silent" {
		t.Fatalf("row %#v; want the silent receiver without last_advertised", rows[1])
	}
	if rows[0]["receiver"] != "receiver-a" || rows[0]["status"] != "live" || rows[0]["pool"] != "pool-a" {
		t.Fatalf("unexpected JSON row: %#v", rows[0])
	}
	credentials := rows[0]["profiles"].([]any)[0].(map[string]any)["credentials"]
	want := []any{
		map[string]any{"name": "model", "env": "MODEL_API_KEY", "configured": true, "source": "file", "status": "ready"},
		map[string]any{"name": "github-token", "env": "GH_TOKEN", "description": "GitHub token for gh", "optional": true, "configured": false, "status": "missing"},
	}
	if !reflect.DeepEqual(credentials, want) {
		t.Fatalf("receivers JSON credentials %v, want each credential's description, source and status", credentials)
	}
	stdout.Reset()
	if err := runReceivers(b.ctx, b.client, nil, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if header := strings.Fields(strings.Split(stdout.String(), "\n")[0]); !slices.Equal(header, []string{"RECEIVER", "POOL", "STATUS", "IN_FLIGHT", "CAPACITY", "READY", "LAST_ADVERTISED", "AGENTS", "GATED"}) {
		t.Fatalf("receivers header %q", header)
	}
	if row := tableRow(stdout.String(), "receiver-a"); len(row) != 9 || !slices.Equal(row[:6], []string{"receiver-a", "pool-a", "live", "0", "1", "1/1"}) || !slices.Equal(row[7:], []string{"claude", "-"}) {
		t.Fatalf("receivers output %q; want receiver-a live with its ready profile's agent", stdout.String())
	}
	if row := tableRow(stdout.String(), "receiver-b"); !slices.Equal(row, []string{"receiver-b", "pool-a", "silent", "0", "0", "0/1", "-", "claude", "-"}) {
		t.Fatalf("receivers output %q; want receiver-b silent with no age", stdout.String())
	}
}

// A receiver whose advertisement says it claims nothing shows why, in text and JSON, as the wire's gate token.
func TestReceiversShowsGated(t *testing.T) {
	b := newBus(t)
	b.produce(t, operator.PoolReceiversTopic("pool-a"), "receiver-a", b.sign(t, &wire.Advertisement{Receiver: "receiver-a", Pool: "pool-a",
		Offers: []wire.Offer{{Profile: "lab", Agent: "claude", InlineLimit: 49152}}, Capacity: 1, AtMS: time.Now().Add(time.Second).UnixMilli(), Gated: wire.GatedSuspended}))
	var stdout, stderr bytes.Buffer
	if err := runReceivers(b.ctx, b.client, nil, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if row := tableRow(stdout.String(), "receiver-a"); len(row) != 9 || row[2] != "live" || row[8] != "suspended" {
		t.Fatalf("receivers output %q; want receiver-a live, GATED suspended", stdout.String())
	}
	stdout.Reset()
	if err := runReceivers(b.ctx, b.client, []string{"-F", "json"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), `"gated": "suspended"`) {
		t.Fatalf("receivers JSON %s; want gated", stdout.String())
	}
}

func TestReceiversShowsEnded(t *testing.T) {
	b := newBus(t)
	end, err := operator.EncodeRecord(operator.Record{Kind: "end", Receiver: "receiver-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.service.Operator.ProduceSync(b.ctx, &kgo.Record{Topic: operator.OperatorTopic, Value: end}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if err := runReceivers(b.ctx, b.client, nil, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if row := tableRow(stdout.String(), "receiver-a"); !slices.Equal(row, []string{"receiver-a", "pool-a", "ended", "0", "0", "0/0", "-", "-", "-"}) || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want receiver-a ended", stdout.String(), stderr.String())
	}
	stdout.Reset()
	if err := runReceivers(b.ctx, b.client, []string{"--format", "json"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var listed map[string]any
	want := map[string]any{"receivers": []any{map[string]any{"receiver": "receiver-a", "pool": "pool-a", "profiles": []any{}, "capacity": 0.0, "in_flight": 0.0, "status": "ended"}}}
	if err := json.Unmarshal(stdout.Bytes(), &listed); err != nil || !reflect.DeepEqual(listed, want) {
		t.Fatalf("stdout %q, want %v", stdout.String(), want)
	}
}

func TestSubmitNeverPrintsCredential(t *testing.T) {
	b := newBus(t)
	var stdout, stderr bytes.Buffer
	if err := runSubmit(b.ctx, b.client, []string{"--prompt", "work"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stdout.String()+stderr.String(), credentialText) {
		t.Fatalf("submit printed the credential: stdout %q stderr %q", stdout.String(), stderr.String())
	}
	if records, err := readTopic(b.ctx, b.receiver, operator.HostTopic("tenant-a", "host-a")); err != nil || len(records) != 1 {
		t.Fatalf("host topic holds %d records, %v; want the key registration alone", len(records), err)
	}
}

// A follow-up command submit cannot build fails before the submit, so no run is left whose ID was never printed.
func TestSubmitFollowUpErrorSubmitsNothing(t *testing.T) {
	b := newBus(t)
	t.Setenv("WHERRY_CONFIG", "~/host.yaml")
	t.Setenv("HOME", "")
	var stdout, stderr bytes.Buffer
	err := runSubmit(b.ctx, b.client, []string{"--prompt", "work"}, &stdout, &stderr)
	runs, runsErr := b.client.Runs(b.ctx)
	if err == nil || runsErr != nil || len(runs.Runs) != 0 {
		t.Fatalf("submit = %v, %d runs (%v); want the error and no run", err, len(runs.Runs), runsErr)
	}
}

func TestSubmitModelOutsideTheTerms(t *testing.T) {
	b := newBus(t)
	var stdout, stderr bytes.Buffer
	err := runSubmit(b.ctx, b.client, []string{"--prompt", "work", "--agent", "claude", "--model", "sonnet"}, &stdout, &stderr)
	if !errors.Is(err, busclient.ErrInvalidInput) || !strings.Contains(err.Error(), "model sonnet is not in agent claude's models in pool pool-a") || stdout.Len() != 0 {
		t.Fatalf("submit = %v, stdout %q; want the model, agent and pool named", err, stdout.String())
	}
}

// waitOutput publishes a completed result with parts for an admitted run and returns what wait prints.
func waitOutput(t *testing.T, parts []wire.Part) string {
	t.Helper()
	b := newBus(t)
	admitted := b.admitted(t)
	runID := admitted.submission.Wherry.Run
	b.feed(t, runID, b.result(t, admitted, parts), b.status(t, admitted, "terminal-1", "terminal", now(wire.TaskStateCompleted)))
	var stdout, stderr bytes.Buffer
	if err := runWait(b.ctx, b.client, []string{runID, "--timeout", "5s"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	return stdout.String()
}

func TestWaitPrintsNonTextPartPlaceholders(t *testing.T) {
	got := waitOutput(t, []wire.Part{
		{Text: "done"},
		{Raw: wire.StdBytes("hello"), MediaType: "text/plain"},
		{URL: "https://example.test/report.pdf"},
	})
	if want := "done\n[raw text/plain 5 bytes]\n[url https://example.test/report.pdf]\n"; replyText(got) != want || keyValues(got)["state"] != "task_state_completed" {
		t.Fatalf("stdout %q, want %q", got, want)
	}
}

func TestWaitPrintsDataPart(t *testing.T) {
	got := waitOutput(t, []wire.Part{{Data: jsontext.Value(`{"answer":42,"items":["a","b"]}`), MediaType: "application/json"}})
	if want := "{\"answer\":42,\"items\":[\"a\",\"b\"]}\n"; replyText(got) != want {
		t.Fatalf("stdout %q, want %q", got, want)
	}
}

// publishFailedRun admits a run and fails it.
func publishFailedRun(t *testing.T) (*bus, task) {
	t.Helper()
	b := newBus(t)
	admitted := b.admitted(t)
	status := now(wire.TaskStateFailed)
	status.Message = &wire.Message{MessageID: "msg-status", Role: wire.RoleAgent, Parts: []wire.Part{{Text: "the agent exited with status 1"}}, Extensions: []string{wire.ExtensionURI}}
	runID := admitted.submission.Wherry.Run
	result := &wire.Result{Task: wire.Task{ID: runID, ContextID: runID, History: []wire.Message{admitted.submission.Message}, Status: status, Artifacts: []wire.Artifact{}},
		Wherry: wire.ResultBinding{ReceiverBinding: b.binding(admitted), TaskHash: admitted.hash}}
	b.feed(t, runID, b.sign(t, result), b.status(t, admitted, "failed", "terminal", status))
	return b, admitted
}

// cancelRun reads the host's cancel from pool-a's events and writes its CANCELED terminal.
func (b *bus) cancelRun(t *testing.T, admitted task) {
	t.Helper()
	state, err := operator.Load(b.ctx, b.receiver)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := operator.ReadKeys(b.ctx, b.receiver, operator.HostKeyTopics(state, "pool-a"))
	if err != nil {
		t.Fatal(err)
	}
	records, err := readTopic(b.ctx, b.receiver, operator.PoolEventsTopic("pool-a"))
	if err != nil || len(records) != 1 {
		t.Fatalf("pool events hold %d records, %v", len(records), err)
	}
	runID := admitted.submission.Wherry.Run
	if cancel, err := operator.AuthorizeCancel(state, keys, records[0].Value, "pool-a", "tenant-a"); err != nil || cancel.Run != runID {
		t.Fatalf("cancel %#v, %v", cancel, err)
	}
	b.feed(t, runID, b.status(t, admitted, runID+"/1/canceled", "terminal", now(wire.TaskStateCanceled)))
}

func TestWaitPrintsFailed(t *testing.T) {
	b, admitted := publishFailedRun(t)
	runID := admitted.submission.Wherry.Run
	var stdout, stderr bytes.Buffer
	err := runWait(b.ctx, b.client, []string{runID, "--timeout", "5s"}, &stdout, &stderr)
	if err == nil || err.Error() != "run ended in task_state_failed" {
		t.Fatalf("error %v", err)
	}
	want := "the agent exited with status 1\n"
	if got := stdout.String(); replyText(got) != want || keyValues(got)["state"] != "task_state_failed" || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want %q", stdout.String(), stderr.String(), want)
	}
}

func TestCancelCLI(t *testing.T) {
	b := newBus(t)
	admitted := b.admitted(t)
	runID := admitted.submission.Wherry.Run
	var stdout, stderr bytes.Buffer
	if err := runCancel(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if stdout.String() != "run="+runID+" cancel requested\n" || stderr.Len() != 0 {
		t.Fatalf("cancel stdout %q stderr %q", stdout.String(), stderr.String())
	}
	b.cancelRun(t, admitted)
	stdout.Reset()
	err := runWait(b.ctx, b.client, []string{runID, "--timeout", "5s"}, &stdout, &stderr)
	if err == nil || err.Error() != "run ended in task_state_canceled" {
		t.Fatalf("wait error %v", err)
	}
	if keyValues(stdout.String())["state"] != "task_state_canceled" || replyText(stdout.String()) != "" || stderr.Len() != 0 {
		t.Fatalf("wait stdout %q stderr %q", stdout.String(), stderr.String())
	}
	stdout.Reset()
	if err := runEvents(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n"); len(lines) != 3 ||
		!slices.Equal(strings.Fields(lines[2])[1:4], []string{"terminal", "task_state_canceled", "receiver-a"}) {
		t.Fatalf("events stdout %q", stdout.String())
	}
	if err := runCancel(b.ctx, b.client, []string{"run-missing"}, &stdout, &stderr); err == nil || err.Error() != "cancel run-missing: run not found" {
		t.Fatalf("cancel of an unknown run: got %v", err)
	}
}

func TestStatusOfAWorkingRunExitsZero(t *testing.T) {
	b := newBus(t)
	runID := b.admitted(t).submission.Wherry.Run
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatalf("status of a WORKING run: %v", err)
	}
	if rows := keyValues(stdout.String()); rows["run"] != runID || rows["state"] != "task_state_working" || rows["pool"] != "pool-a" || rows["message"] != "" || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want the run task_state_working", stdout.String(), stderr.String())
	}
}

func TestStatusPrintsFailed(t *testing.T) {
	b, admitted := publishFailedRun(t)
	runID := admitted.submission.Wherry.Run
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if rows := keyValues(stdout.String()); rows["state"] != "task_state_failed" || rows["message"] != "the agent exited with status 1" || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want the run failed with its message", stdout.String(), stderr.String())
	}
}

func TestWaitAndStatusReportAnUnclaimedRunPastItsStartBy(t *testing.T) {
	b := newBus(t)
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(2 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	start := time.Now()
	err = runWait(b.ctx, b.client, []string{submitted.RunID, "--timeout", "20s"}, &stdout, &stderr)
	if elapsed := time.Since(start); elapsed > 6*time.Second {
		t.Fatalf("wait returned after %s, want soon after the 2s task_started_by", elapsed)
	}
	if err == nil || !strings.HasPrefix(err.Error(), "not started by task_started_by (") || !strings.HasSuffix(err.Error(), "): no receiver claimed the task; now: lab on receiver-a advertises room") {
		t.Fatalf("wait error %v", err)
	}
	if rows := keyValues(stdout.String()); rows["state"] != "task_state_submitted" || len(rows) != 2 || replyText(stdout.String()) != "" || stderr.Len() != 0 {
		t.Fatalf("wait stdout %q stderr %q, want the run's state alone", stdout.String(), stderr.String())
	}
	unclaimed := err.Error()
	stdout.Reset()
	if err := runStatus(b.ctx, b.client, []string{submitted.RunID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if rows := keyValues(stdout.String()); rows["state"] != "task_state_submitted" || rows["unclaimed"] != unclaimed || stderr.Len() != 0 {
		t.Fatalf("status stdout %q stderr %q, want unclaimed %q", stdout.String(), stderr.String(), unclaimed)
	}
}

// When wait's timeout passes on a queued run, it says why the run waits and that a cancel waits for a claim, as status
// does.
func TestWaitTimeoutSaysWhyARunWaits(t *testing.T) {
	b := newBus(t)
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Hour), StartBy: time.Now().Add(10 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if err := runCancel(b.ctx, b.client, []string{submitted.RunID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	var exit *exitError
	if err := runWait(b.ctx, b.client, []string{submitted.RunID, "--timeout", "1s"}, &stdout, &stderr); !errors.As(err, &exit) || exit.code != timeoutCode {
		t.Fatalf("wait = %v, want the timeout", err)
	}
	waited := keyValues(stdout.String())
	if waited["state"] != "task_state_submitted" || waited["waiting"] != "queued: lab on receiver-a advertises room" || !strings.HasPrefix(waited["cancel"], "requested ") || stderr.Len() != 0 {
		t.Fatalf("wait stdout %q stderr %q, want the waiting reason and the pending cancel", stdout.String(), stderr.String())
	}
	stdout.Reset()
	if err := runStatus(b.ctx, b.client, []string{submitted.RunID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if rows := keyValues(stdout.String()); rows["waiting"] != waited["waiting"] || rows["cancel"] != waited["cancel"] {
		t.Fatalf("status stdout %q, want wait's waiting and cancel rows %v", stdout.String(), waited)
	}
}

// resubmitted submits a run, ends it key-lost and has the host resubmit it, returning the run and its replacement.
func (b *bus) resubmitted(t *testing.T) (string, string) {
	t.Helper()
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Hour), StartBy: time.Now().Add(10 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	runID := submitted.RunID
	admitted := b.tasks(t, runID)[0]
	value := &wire.RunStatus{StatusUpdate: wire.TaskStatusUpdateEvent{TaskID: runID, ContextID: runID, Status: now(wire.TaskStateFailed)},
		Wherry: wire.StatusBinding{ReceiverBinding: b.binding(admitted), EventID: "terminal-1", Kind: "terminal", Event: wire.EventKeyLost, TaskHash: admitted.hash}}
	b.feed(t, runID, b.echo(t, admitted), b.status(t, admitted, "claimed-1", "claimed", now(wire.TaskStateWorking)), b.sign(t, value))
	status, err := b.client.Status(b.ctx, runID)
	if err != nil || status.Replacement == "" {
		t.Fatalf("status %#v, %v; want the run resubmitted", status, err)
	}
	return runID, status.Replacement
}

// wait of a resubmitted run says at its timeout why the last run of the chain waits and that its cancel is pending.
func TestWaitTimeoutOfAResubmittedRunSaysWhyItsReplacementWaits(t *testing.T) {
	b := newBus(t)
	runID, _ := b.resubmitted(t)
	var stdout, stderr bytes.Buffer
	if err := runCancel(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	var exit *exitError
	if err := runWait(b.ctx, b.client, []string{runID, "--timeout", "1s"}, &stdout, &stderr); !errors.As(err, &exit) || exit.code != timeoutCode {
		t.Fatalf("wait = %v, want the timeout", err)
	}
	if rows := keyValues(stdout.String()); rows["waiting"] != "queued: lab on receiver-a advertises room" || !strings.HasPrefix(rows["cancel"], "requested ") {
		t.Fatalf("wait stdout %q, want the replacement's waiting reason and pending cancel", stdout.String())
	}
}

func TestStatusOfAnUnknownRunFails(t *testing.T) {
	b := newBus(t)
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, []string{"run-missing"}, &stdout, &stderr); !errors.Is(err, busclient.ErrRunNotFound) || stdout.Len() != 0 {
		t.Fatalf("status of an unknown run: %v, stdout %q", err, stdout.String())
	}
}

func TestStatusListsRuns(t *testing.T) {
	b := newBus(t)
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, nil, &stdout, &stderr); err != nil || stdout.Len() != 0 || stderr.String() != "No runs\n" {
		t.Fatalf("empty list: %v, stdout %q stderr %q", err, stdout.String(), stderr.String())
	}
	stderr.Reset()
	working := b.admitted(t).submission.Wherry.Run
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if err := runStatus(b.ctx, b.client, nil, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if len(lines) != 3 || !slices.Equal(strings.Fields(lines[0]), []string{"RUN", "POOL", "MODEL", "STATE"}) ||
		!slices.Equal(strings.Fields(lines[1]), []string{submitted.RunID, "pool-a", "-", "task_state_submitted"}) ||
		!slices.Equal(strings.Fields(lines[2]), []string{working, "pool-a", "-", "task_state_working"}) || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want both runs, latest first", stdout.String(), stderr.String())
	}
}

func TestEventsPrintsStatusesAndChunkCounts(t *testing.T) {
	b := newBus(t)
	submitted, err := b.client.Submit(b.ctx, busclient.SubmitInput{Selector: []wire.Requirement{}, Prompt: "work", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	admitted := b.tasks(t, submitted.RunID)[0]
	extensions := []string{wire.ExtensionURI}
	// The terminal counts its attempt's chunks.
	rejected := b.sign(t, &wire.RunStatus{
		StatusUpdate: wire.TaskStatusUpdateEvent{TaskID: submitted.RunID, ContextID: submitted.RunID, Status: wire.TaskStatus{State: wire.TaskStateRejected, Timestamp: "2026-10-17T10:00:00.000Z",
			Message: &wire.Message{MessageID: "msg-1", Role: wire.RoleAgent, Parts: []wire.Part{{Text: "not started by task_started_by (2026-10-17T10:00:00Z)"}}, Extensions: extensions}}},
		Wherry: wire.StatusBinding{ReceiverBinding: b.binding(admitted), EventID: "terminal-1", Kind: "terminal", TaskHash: admitted.hash, TranscriptChunks: 2},
	})
	records := [][]byte{b.echo(t, admitted), rejected}
	for seq := range int64(2) {
		records = append(records, b.sign(t, &wire.Chunk{
			ArtifactUpdate: wire.TaskArtifactUpdateEvent{TaskID: submitted.RunID, ContextID: submitted.RunID, Append: seq > 0, Artifact: wire.Artifact{
				ArtifactID: "transcript", Parts: []wire.Part{{Text: "line", MediaType: "application/x-ndjson"}}, Extensions: extensions,
			}},
			Wherry: wire.ChunkBinding{ReceiverBinding: b.binding(admitted), TaskHash: admitted.hash, Seq: seq},
		}))
	}
	b.feed(t, submitted.RunID, records...)
	var stdout, stderr bytes.Buffer
	if err := runEvents(b.ctx, b.client, []string{submitted.RunID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	want := "ATTEMPT  KIND      STATE                RECEIVER    TIME                      MESSAGE\n" +
		"1        terminal  task_state_rejected  receiver-a  2026-10-17T10:00:00.000Z  not started by task_started_by (2026-10-17T10:00:00Z)\n" +
		"\nATTEMPT  CHUNKS\n1        2\n"
	if stdout.String() != want {
		t.Fatalf("stdout %q, want %q", stdout.String(), want)
	}
}

const (
	placingFiltered  = "waiting for placement (1 nodes evaluated, 1 filtered, 0 exhausted)"
	placingExhausted = "waiting for placement (2 nodes evaluated, 0 filtered, 2 exhausted)"
)

// placingStatus is a placing status as receiver-a writes it: WORKING, one text part, no log offset.
func (b *bus) placingStatus(t *testing.T, admitted task, eventID, timestamp, text string) []byte {
	status := wire.TaskStatus{State: wire.TaskStateWorking, Timestamp: timestamp,
		Message: &wire.Message{MessageID: "msg-" + eventID, Role: wire.RoleAgent, Parts: []wire.Part{{Text: text}}, Extensions: []string{wire.ExtensionURI}}}
	return b.status(t, admitted, eventID, "placing", status)
}

// placingRun admits a run whose job waits for placement twice, for a different reason each time, and returns the two
// placing statuses' timestamps.
func placingRun(t *testing.T) (*bus, string, [2]string) {
	t.Helper()
	b := newBus(t)
	admitted := b.admitted(t)
	runID := admitted.submission.Wherry.Run
	times := [2]string{now(wire.TaskStateWorking).Timestamp, now(wire.TaskStateWorking).Timestamp}
	b.feed(t, runID, b.placingStatus(t, admitted, "placing-1", times[0], placingFiltered),
		b.placingStatus(t, admitted, "placing-2", times[1], placingExhausted))
	return b, runID, times
}

func TestStatusShowsPlacing(t *testing.T) {
	b, runID, _ := placingRun(t)
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if rows := keyValues(stdout.String()); rows["state"] != "task_state_working" || rows["message"] != placingExhausted || stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want the latest placing message", stdout.String(), stderr.String())
	}
}

// workingLine is a working status's text, the agent's report of its current step.
const workingLine = "running the receiver tests"

// workingRun admits a run whose job started and whose agent reported workingLine, and returns the working status's
// timestamp.
func workingRun(t *testing.T) (*bus, string, string) {
	t.Helper()
	b := newBus(t)
	admitted := b.admitted(t)
	runID := admitted.submission.Wherry.Run
	status := now(wire.TaskStateWorking)
	status.Message = &wire.Message{MessageID: "msg-working-1", Role: wire.RoleAgent, Parts: []wire.Part{{Text: workingLine}}, Extensions: []string{wire.ExtensionURI}}
	b.feed(t, runID, b.status(t, admitted, "started-1", "started", now(wire.TaskStateWorking)), b.status(t, admitted, "working-1", "working", status))
	return b, runID, status.Timestamp
}

func TestStatusAndEventsShowTheWorkingLine(t *testing.T) {
	b, runID, timestamp := workingRun(t)
	var stdout, stderr bytes.Buffer
	if err := runStatus(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if rows := keyValues(stdout.String()); rows["state"] != "task_state_working" || rows["message"] != workingLine || stderr.Len() != 0 {
		t.Fatalf("status stdout %q stderr %q, want the working line", stdout.String(), stderr.String())
	}
	stdout.Reset()
	if err := runEvents(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if want := strings.Fields("1 working task_state_working receiver-a " + timestamp + " " + workingLine); len(lines) != 4 || !slices.Equal(strings.Fields(lines[3]), want) || stderr.Len() != 0 {
		t.Fatalf("events stdout %q stderr %q, want the working status last as %q", stdout.String(), stderr.String(), want)
	}
}

func TestEventsListPlacing(t *testing.T) {
	b, runID, times := placingRun(t)
	var stdout, stderr bytes.Buffer
	if err := runEvents(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if len(lines) != 4 || !slices.Equal(strings.Fields(lines[1])[:3], []string{"1", "claimed", "task_state_working"}) ||
		!slices.Equal(strings.Fields(lines[2]), strings.Fields("1 placing task_state_working receiver-a "+times[0]+" "+placingFiltered)) ||
		!slices.Equal(strings.Fields(lines[3]), strings.Fields("1 placing task_state_working receiver-a "+times[1]+" "+placingExhausted)) ||
		stderr.Len() != 0 {
		t.Fatalf("stdout %q stderr %q, want claimed then both placing statuses", stdout.String(), stderr.String())
	}
}

func TestLogsPrintsTheLatestAttemptsLines(t *testing.T) {
	b, runID := transcriptRun(t)
	var stdout, stderr bytes.Buffer
	if err := runLogs(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	wantOut := "{\"type\":\"start\"}\nsecond [redacted:model]\n\xff\xfe\n\"q\"\n\n" + transcriptBig + "\ntail\nstale past the second attempt's first line\n"
	wantErr := "Warning: line at offset 40 not stored (sha256 " + hashOf("x") + ", 600000 bytes)\nWarning: model redacted 1 times\n"
	if stdout.String() != wantOut || stderr.String() != wantErr {
		t.Fatalf("stdout %q stderr %q, want %q and %q", stdout.String(), stderr.String(), wantOut, wantErr)
	}
	stdout.Reset()
	stderr.Reset()
	if err := runEvents(b.ctx, b.client, []string{runID}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "  using [redacted:model]\n") || stderr.String() != "Warning: model redacted 1 times\n" {
		t.Fatalf("events stdout %q stderr %q", stdout.String(), stderr.String())
	}
}

// An empty prompt is refused however it is given: as text, as an empty file through @FILE or as empty standard input
// through @-; --prompt-file is an unknown flag.
func TestEmptyPromptIsRefused(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty.md")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	defer func(previous io.Reader) { stdin = previous }(stdin)
	stdin = strings.NewReader("")
	for name, value := range map[string]string{"text": "", "file": "@" + empty, "standard input": "@-"} {
		var stderr bytes.Buffer
		if err := runSubmit(context.Background(), nil, []string{"--prompt", value}, &stderr, &stderr); err == nil || err.Error() != "--prompt is empty" {
			t.Fatalf("submit with an empty prompt as %s: %v", name, err)
		}
	}
	var stderr bytes.Buffer
	if err := runSubmit(context.Background(), nil, []string{"--prompt-file", empty}, &stderr, &stderr); err == nil || !strings.Contains(err.Error(), "flag provided but not defined: -prompt-file") {
		t.Fatalf("submit --prompt-file: %v; want the unknown-flag error", err)
	}
	if err := runSubmit(context.Background(), nil, nil, &stderr, &stderr); err == nil || err.Error() != "submit requires --prompt" {
		t.Fatalf("submit without --prompt: %v", err)
	}
}

// --prompt reads its value as every flag does: the text as given, @FILE for the file's contents, with ~ expanded, and @-
// for standard input, though the directory holds a file named -.
func TestPromptReadsTextFileAndStandardInput(t *testing.T) {
	b := newBus(t)
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	for name, contents := range map[string]string{"-": "from the file named -", "brief.md": "from the file"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	defer func(previous io.Reader) { stdin = previous }(stdin)
	submit := func(value string) string {
		t.Helper()
		stdin = strings.NewReader("from standard input")
		var stdout, stderr bytes.Buffer
		if err := runSubmit(b.ctx, b.client, []string{"--prompt", value}, &stdout, &stderr); err != nil {
			t.Fatalf("submit --prompt %q: %v", value, err)
		}
		runID := submittedID(stdout.String())
		return b.tasks(t, runID)[0].submission.Message.Parts[0].Text
	}
	for value, want := range map[string]string{"the text": "the text", "@brief.md": "from the file", "@~/brief.md": "from the file", "@-": "from standard input"} {
		if text := submit(value); !strings.Contains(text, want) || (want != "from the file" && strings.Contains(text, "from the file")) {
			t.Fatalf("--prompt %q gave prompt %q, want %q", value, text, want)
		}
	}
	for value, want := range map[string]string{
		"@":           "--prompt @ names no file; a value starting with @ names a file, and @- standard input",
		"@missing.md": "--prompt @missing.md: open missing.md: no such file or directory; a value starting with @ names a file",
	} {
		var stdout, stderr bytes.Buffer
		if err := runSubmit(b.ctx, b.client, []string{"--prompt", value}, &stdout, &stderr); err == nil || err.Error() != want {
			t.Fatalf("submit --prompt %q = %v; want %q", value, err, want)
		}
	}
}

func TestCleanupRefusesAnUnfinishedRun(t *testing.T) {
	b := newBus(t)
	runID := b.admitted(t).submission.Wherry.Run
	if err := b.client.Cleanup(b.ctx, runID); !errors.Is(err, busclient.ErrInvalidInput) || !strings.Contains(err.Error(), "has not ended") {
		t.Fatalf("cleanup of a working run: %v", err)
	}
}

func TestCleanupRecognizesAFailedRunAsEnded(t *testing.T) {
	b, admitted := publishFailedRun(t)
	if err := b.client.Cleanup(b.ctx, admitted.submission.Wherry.Run); err == nil || !strings.Contains(err.Error(), "no storage credential") || strings.Contains(err.Error(), "has not ended") {
		t.Fatalf("cleanup of a failed run: %v", err)
	}
}

func TestUsageErrors(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(*bytes.Buffer) error
		want string
	}{
		{"submit argument", func(stderr *bytes.Buffer) error {
			return runSubmit(context.Background(), nil, []string{"--selector", "a=b", "extra"}, stderr, stderr)
		}, "usage: wherry host submit"},
		{"submit labels", func(stderr *bytes.Buffer) error {
			return runSubmit(context.Background(), nil, []string{"--selector", "a=b", "--labels", "region=eu", "--prompt", "p"}, stderr, stderr)
		}, "flag provided but not defined: -labels"},
		{"cancel argument", func(stderr *bytes.Buffer) error {
			return runCancel(context.Background(), nil, []string{"run-a", "extra"}, stderr, stderr)
		}, "usage: wherry host cancel"},
		{"wait argument", func(stderr *bytes.Buffer) error {
			return runWait(context.Background(), nil, []string{"run-a", "extra"}, stderr, stderr)
		}, "usage: wherry host result"},
		{"wait quiet", func(stderr *bytes.Buffer) error {
			return runWait(context.Background(), nil, []string{"run-a", "-q"}, stderr, stderr)
		}, "flag provided but not defined: -q"},
		{"wait long quiet", func(stderr *bytes.Buffer) error {
			return runWait(context.Background(), nil, []string{"run-a", "--quiet"}, stderr, stderr)
		}, "flag provided but not defined: -quiet"},
		{"wait result only", func(stderr *bytes.Buffer) error {
			return runWait(context.Background(), nil, []string{"run-a", "--result-only"}, stderr, stderr)
		}, "flag provided but not defined: -result-only"},
		{"logs argument", func(stderr *bytes.Buffer) error {
			return runLogs(context.Background(), nil, []string{"run-a", "extra"}, stderr, stderr)
		}, "usage: wherry host logs"},
		{"logs offset", func(stderr *bytes.Buffer) error {
			return runLogs(context.Background(), nil, []string{"run-a", "--offset", "1"}, stderr, stderr)
		}, "flag provided but not defined: -offset"},
		{"logs limit", func(stderr *bytes.Buffer) error {
			return runLogs(context.Background(), nil, []string{"run-a", "--limit", "1"}, stderr, stderr)
		}, "flag provided but not defined: -limit"},
		{"removed watch", func(stderr *bytes.Buffer) error {
			return run([]string{"watch", "run-a"}, stderr, stderr)
		}, "unknown command \"watch\""},
		{"removed transcript", func(stderr *bytes.Buffer) error {
			return run([]string{"transcript", "run-a"}, stderr, stderr)
		}, "unknown command \"transcript\""},
		{"status argument", func(stderr *bytes.Buffer) error {
			return runStatus(context.Background(), nil, []string{"run-a", "extra"}, stderr, stderr)
		}, "usage: wherry host status"},
		{"submit selector", func(stderr *bytes.Buffer) error {
			return runSubmit(context.Background(), nil, []string{"--selector", "runtime==exec", "--prompt", "p"}, stderr, stderr)
		}, "selector: requirement values must be valid and unique"},
		{"submit end-by", func(stderr *bytes.Buffer) error {
			return runSubmit(context.Background(), nil, []string{"--selector", "a=b", "--prompt", "p", "--end-by", "0s"}, stderr, stderr)
		}, "--end-by: not after now"},
		{"wait timeout", func(stderr *bytes.Buffer) error {
			return runWait(context.Background(), nil, []string{"run-a", "--timeout", "0s"}, stderr, stderr)
		}, "timeout must be positive"},
		{"receiver without run", func(stderr *bytes.Buffer) error {
			return run([]string{"receiver", "--bundle-file", "x"}, stderr, stderr)
		}, "usage: wherry receiver <run|rotate --key>"},
		{"receiver with another verb", func(stderr *bytes.Buffer) error {
			return run([]string{"receiver", "start", "--bundle-file", "x"}, stderr, stderr)
		}, "usage: wherry receiver <run|rotate --key>"},
		{"removed enrol", func(stderr *bytes.Buffer) error {
			return run([]string{"enrol", "list"}, stderr, stderr)
		}, "unknown command \"enrol\""},
		{"removed secret", func(stderr *bytes.Buffer) error {
			return run([]string{"secret", "put", "token"}, stderr, stderr)
		}, "unknown command \"secret\""},
		{"removed await", func(stderr *bytes.Buffer) error {
			return run(strings.Fields("await run-a"), stderr, stderr)
		}, "unknown command \"await\""},
		{"removed resume", func(stderr *bytes.Buffer) error {
			return run([]string{"resume", "run-a"}, stderr, stderr)
		}, "unknown command \"resume\""},
		{"removed init", func(stderr *bytes.Buffer) error {
			return run([]string{"init"}, stderr, stderr)
		}, "unknown command \"init\""},
		{"removed key", func(stderr *bytes.Buffer) error {
			return run([]string{"key"}, stderr, stderr)
		}, "unknown command \"key\""},
		{"removed receivers", func(stderr *bytes.Buffer) error {
			return run([]string{"receivers"}, stderr, stderr)
		}, "unknown command \"receivers\""},
		{"removed mcp", func(stderr *bytes.Buffer) error {
			return run([]string{"mcp"}, stderr, stderr)
		}, "unknown command \"mcp\""},
		{"removed cleanup", func(stderr *bytes.Buffer) error {
			return run([]string{"cleanup"}, stderr, stderr)
		}, "unknown command \"cleanup\""},
		{"removed host key", func(stderr *bytes.Buffer) error {
			return run([]string{"host", "key", "rotate"}, stderr, stderr)
		}, "unknown host command \"key\""},
		{"host rotate without --key", func(stderr *bytes.Buffer) error {
			return run([]string{"host", "rotate"}, stderr, stderr)
		}, "usage: wherry host rotate --key|--scram [--format json|yaml] [--config-file <file>]"},
		{"receiver rotate without --key", func(stderr *bytes.Buffer) error {
			return run([]string{"receiver", "rotate"}, stderr, stderr)
		}, "usage: wherry receiver rotate --key [--format json|yaml] [--config-file <file>]"},
		{"receiver rotate with an extra argument", func(stderr *bytes.Buffer) error {
			return run([]string{"receiver", "rotate", "--key", "extra"}, stderr, stderr)
		}, "usage: wherry receiver rotate --key [--format json|yaml] [--config-file <file>]"},
		{"receiver run with the removed rotation flag", func(stderr *bytes.Buffer) error {
			return run([]string{"receiver", "run", "--rotate-key"}, stderr, stderr)
		}, "flag provided but not defined: -rotate-key"},
		{"removed host cleanup", func(stderr *bytes.Buffer) error {
			return run([]string{"host", "cleanup", "run-a"}, stderr, stderr)
		}, "unknown host command \"cleanup\""},
		{"removed reset verb", func(stderr *bytes.Buffer) error {
			return run([]string{"dev", "reset"}, stderr, stderr)
		}, "usage: wherry dev"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			if err := test.call(&output); err == nil || !strings.HasPrefix(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
}

func TestKeyAndInit(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config.yaml")
	keyPath := filepath.Join(dir, "keys", "host.key")
	if err := os.WriteFile(config, []byte("bundle: "+filepath.Join(dir, "missing.yaml")+"\nhost_key: "+keyPath+"\nstate_dir: "+dir+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if err := run([]string{"host", "init", "--config-file", config}, &stdout, &stderr); err == nil || !strings.HasPrefix(err.Error(), "read bundle") {
		t.Fatalf("init without a bundle: %v", err)
	}
	key, err := trust.LoadSigningKeyFile(keyPath)
	if err != nil {
		t.Fatalf("init did not create the host key: %v", err)
	}
	if err := run([]string{"host", "init", "--config-file", config}, &stdout, &stderr); err == nil || !strings.HasPrefix(err.Error(), "read bundle") {
		t.Fatalf("second init: %v", err)
	}
	if again, err := trust.LoadSigningKeyFile(keyPath); err != nil || !again.Equal(key) {
		t.Fatal("second init replaced the host key")
	}
	if err := run([]string{"host", "rotate", "--key", "--config-file", config, "extra"}, &stdout, &stderr); err == nil || err.Error() != "usage: wherry host rotate --key|--scram [--format json|yaml] [--config-file <file>]" {
		t.Fatalf("got %v, want host rotate usage error", err)
	}
}

func TestSubmitBadGitInputWithoutReceiver(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := runSubmit(context.Background(), &busclient.Host{}, []string{"--selector", "runtime=exec", "--prompt", "x", "--git", "https://user:s3cr3t@git.example.test/r.git@main"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "https git remote must not carry user information") || strings.Contains(err.Error(), "s3cr3t") {
		t.Fatalf("submit error %v, want the git rule before receiver matching", err)
	}
}

func TestSubmitGitFlags(t *testing.T) {
	b := newBus(t)
	hostKey := "git.example.test ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl\n"
	dir := t.TempDir()
	for name, contents := range map[string]string{"known_hosts": hostKey, "other_known_hosts": "# the shorter prefix's key\n" + hostKey, "deploy-key": "deploy-key-value"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	b.credentials["deploy-key"] = credential.Source{File: filepath.Join(dir, "deploy-key")}
	b.git = []busclient.GitCredential{
		{URL: "ssh://git@git.example.test/", Credential: "model", HostKey: filepath.Join(dir, "other_known_hosts")},
		{URL: "ssh://git@git.example.test/org/", Credential: "deploy-key", HostKey: filepath.Join(dir, "known_hosts")},
	}
	client, err := b.connect(t)()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	base := []string{"--agent", "claude", "--selector", "runtime=exec,!gpu", "--prompt", "fix the bug"}
	for name, test := range map[string]struct {
		flags []string
		want  string
	}{
		"path without git":         {[]string{"--git-path", "repo"}, "--git-path and --git-changes need --git"},
		"changes alone":            {[]string{"--git-changes", "patch"}, "--git-path and --git-changes need --git"},
		"continue and git":         {[]string{"--continue", "run-1", "--git", "https://git.example.test/org/repo.git@main"}, "--continue takes the git input of the run it continues"},
		"continue and git-path":    {[]string{"--continue", "run-1", "--git-path", "repo"}, "--continue takes the git input of the run it continues"},
		"continue and git-changes": {[]string{"--continue", "run-1", "--git-changes", "bundle"}, "--continue takes the git input of the run it continues"},
		"continue an unknown run":  {[]string{"--continue", "run-1"}, "continue: run run-1 is not a run this host submitted under its tenant"},
		"userinfo":                 {[]string{"--git", "https://user:s3cr3t@git.example.test/org/repo.git@main"}, "https git remote must not carry user information"},
		"traversal":                {[]string{"--git", "https://git.example.test/org/repo.git@main", "--git-path", "../x"}, "git path must be a relative path"},
		"outside vcs hosts":        {[]string{"--git", "https://github.com/org/repo.git@main"}, "git remote host github.com is not in pool pool-a's vcs hosts"},
		"vcs host port":            {[]string{"--git", "https://git.example.test:8443/org/repo.git@main"}, "git remote host git.example.test:8443 is not in pool pool-a's vcs hosts"},
		"ssh without key":          {[]string{"--git", "ssh://deploy@git.example.test/org/repo.git@main"}, "ssh git remote requires host_key"},
		"changes":                  {[]string{"--git", "https://git.example.test/org/repo.git@main", "--git-changes", "diff"}, "git changes must be bundle, patch or none"},
		"empty ref":                {[]string{"--git", "https://git.example.test/org/repo.git@"}, "--git REMOTE@ needs a branch, tag or commit after @"},
		"empty scp ref":            {[]string{"--git", "git@git.example.test:org/repo.git@"}, "--git REMOTE@ needs a branch, tag or commit after @"},
		"credential twice":         {[]string{"--git", "git@git.example.test:org/repo.git@main", "--credential", "deploy-key:env=DEPLOY_KEY"}, "credential deploy-key is listed twice"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := runSubmit(b.ctx, client, append(slices.Clone(base), test.flags...), &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "s3cr3t") {
				t.Fatalf("submit error %v, want %q", err, test.want)
			}
		})
	}
	if records, err := readTasks(b.ctx, b.receiver, "pool-a"); err != nil || len(records) != 0 {
		t.Fatalf("refused submissions published %d tasks, %v", len(records), err)
	}
	submit := func(flags ...string) wire.Submission {
		t.Helper()
		var stdout, stderr bytes.Buffer
		if err := runSubmit(b.ctx, client, append(slices.Clone(base), flags...), &stdout, &stderr); err != nil {
			t.Fatal(err)
		}
		runID := submittedID(stdout.String())
		return b.tasks(t, runID)[0].submission
	}
	// The longest URL prefix of the remote gives the clone its credential and host key.
	submission := submit("--git", "git@git.example.test:org/repo.git@v1.2.0", "--git-path", "src/repo", "--git-changes", "patch")
	if placement := submission.Wherry.Placement; placement.Agent != "claude" || !reflect.DeepEqual(placement.Selector, []wire.Requirement{
		{Key: "runtime", Operator: wire.OpIn, Values: []string{"exec"}}, {Key: "gpu", Operator: wire.OpDoesNotExist},
	}) {
		t.Fatalf("placement %#v, want the --agent and --selector flags", placement)
	}
	want := wire.GitInput{Remote: "ssh://git@git.example.test/org/repo.git", Ref: "v1.2.0", Path: "src/repo", Credential: "deploy-key", HostKey: hostKey}
	if git := submission.Wherry.Git; git == nil || *git != want || len(submission.Message.Parts) != 1 {
		t.Fatalf("submitted git %+v and parts %+v, want %+v and the prompt alone", git, submission.Message.Parts, want)
	}
	if credentials := submission.Wherry.Credentials; !slices.Equal(credentials, []wire.TaskCredential{{Name: "deploy-key", File: wire.GitCredentialFile}}) {
		t.Fatalf("submitted credentials %+v, want the git entry's at the git credential file", credentials)
	}
	if !slices.Equal(submission.Wherry.Outputs, []wire.ExpectedOutput{{Name: wire.GitPatch}}) {
		t.Fatalf("submitted outputs %+v, want the patch", submission.Wherry.Outputs)
	}
	// A remote under no entry clones anonymously.
	submission = submit("--git", "https://git.example.test/org/repo.git@main")
	if git := submission.Wherry.Git; git == nil || git.Credential != "" || git.HostKey != "" || len(submission.Wherry.Credentials) != 0 {
		t.Fatalf("submitted git %+v and credentials %+v, want an anonymous clone", git, submission.Wherry.Credentials)
	}
	// The current repository and a remote without @REF, an ssh user's @ included, need git on the host; a pinned remote
	// does not.
	t.Setenv("PATH", t.TempDir())
	for _, value := range []string{".", "https://git.example.test/org/repo.git", "ssh://git@git.example.test/org/repo.git", "git@git.example.test:org/repo.git"} {
		var stdout, stderr bytes.Buffer
		err := runSubmit(b.ctx, client, append(slices.Clone(base), "--git", value), &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "git is not on PATH") {
			t.Fatalf("--git %s without git: %v", value, err)
		}
	}
	submit("--git", "ssh://git@git.example.test/org/repo.git@main")
}

func TestParseAnywhere(t *testing.T) {
	for _, args := range [][]string{
		{"run-1", "--config-file", "f", "--timeout", "5m"},
		{"--config-file", "f", "run-1", "--timeout", "5m"},
		{"--config-file", "f", "--timeout", "5m", "run-1"},
	} {
		flags := flag.NewFlagSet("test", flag.ContinueOnError)
		config := flags.String("config-file", "", "")
		timeout := flags.Duration("timeout", 0, "")
		positional, err := parseAnywhere(flags, args)
		if err != nil || !reflect.DeepEqual(positional, []string{"run-1"}) || *config != "f" || *timeout != 5*time.Minute {
			t.Fatalf("%q: positional %q, config %q, timeout %v, %v", args, positional, *config, *timeout, err)
		}
	}
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	if _, err := parseAnywhere(flags, []string{"run-1", "--unknown"}); err == nil {
		t.Fatal("an unknown flag after the argument parsed")
	}
}

func TestOutputSuffixes(t *testing.T) {
	for value, want := range map[string]string{
		"big.bin":             "",
		"big.bin:s3":          "outputs move to S3 by size; drop :s3",
		"big.bin:required":    "outputs are always required; drop :required",
		"big.bin:s3:required": "outputs are always required; drop :required",
		"big.bin:required:s3": "outputs are always required; drop :required",
		"big.bin:needed":      `want <name>, not "big.bin:needed"`,
		"big.bin:s3:s3":       "outputs move to S3 by size; drop :s3",
	} {
		flags := flag.NewFlagSet("submit", flag.ContinueOnError)
		flags.SetOutput(io.Discard)
		var outputs []wire.ExpectedOutput
		flags.Func("output", "", outputFlag(&outputs))
		err := flags.Parse([]string{"--output", value})
		switch {
		case strings.HasPrefix(want, "outputs") || strings.HasPrefix(want, "want"):
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: %v, want %q", value, err, want)
			}
		case err != nil || len(outputs) != 1 || outputs[0] != (wire.ExpectedOutput{Name: "big.bin"}):
			t.Fatalf("%s: outputs %+v, %v", value, outputs, err)
		}
	}
}

func TestVersionNeedsNoConfigOrBroker(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var stdout, stderr bytes.Buffer
	if err := run([]string{"version"}, &stdout, &stderr); err != nil {
		t.Fatalf("version: %v (stderr %q)", err, stderr.String())
	}
	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	if len(lines) < 2 || !strings.HasPrefix(lines[0], "version=") || !strings.HasPrefix(lines[1], "revision=") {
		t.Fatalf("version printed %q, want version= and revision= lines", stdout.String())
	}
}

// readTasks reads every task topic of pool, one after another.
func readTasks(ctx context.Context, client *kgo.Client, pool string) ([]*kgo.Record, error) {
	topics, err := operator.PoolTaskTopics(ctx, kadm.NewClient(client), pool)
	if err != nil {
		return nil, err
	}
	var records []*kgo.Record
	for _, topic := range topics {
		read, err := readTopic(ctx, client, topic)
		if err != nil {
			return nil, err
		}
		records = append(records, read...)
	}
	return records, nil
}

// readTopic reads topic from its start through a reader of its own.
func readTopic(ctx context.Context, client *kgo.Client, topic string) ([]*kgo.Record, error) {
	reader := operator.NewReader(client)
	defer reader.Close()
	return reader.ReadFrom(ctx, topic, 0)
}

// Each shortcut runs the host command of its name, and wherry --help lists them as its shortcuts.
func TestShortcutsRunTheHostCommands(t *testing.T) {
	for name, args := range map[string][]string{
		"submit": {"extra"}, "cancel": nil, "result": nil, "status": {"run-a", "run-b"}, "events": nil, "logs": nil,
	} {
		var stdout, stderr bytes.Buffer
		shortcut := run(append([]string{name}, args...), &stdout, &stderr)
		host := run(append([]string{"host", name}, args...), &stdout, &stderr)
		if shortcut == nil || host == nil || shortcut.Error() != host.Error() || !strings.HasPrefix(host.Error(), "usage: wherry host "+name) {
			t.Errorf("wherry %s = %v and wherry host %s = %v; want the host command's usage from both", name, shortcut, name, host)
		}
	}
	for _, help := range []string{"--help", "-h"} {
		var stdout bytes.Buffer
		if err := run([]string{help}, &stdout, io.Discard); err != nil || !strings.Contains(stdout.String(), "shortcuts for wherry host submit|result|status|events|logs|cancel:\n  wherry submit|result|status|events|logs|cancel\n") {
			t.Errorf("wherry %s = %v printing\n%s\nwant the shortcuts listed", help, err, stdout.String())
		}
	}
}
