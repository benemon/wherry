package operator

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/benemon/wherry/internal/catalog"
	"github.com/benemon/wherry/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"gopkg.in/yaml.v3"
)

type Service struct {
	Operator *kgo.Client // connected as wherry.operator
	Broker   string      // the broker address host bundles carry
	// Roots is the pool every client the service builds verifies the broker against: RootPool of the operator's
	// configuration; nil is the system roots alone.
	Roots *x509.CertPool
	// Tracing is the operator role's tracer provider, nil for none: each command is a root marker span under it.
	Tracing *telemetry.Tracing
	// Storage is the storage keys the operator recorded for a tenant, zero for a tenant without any, which every host
	// bundle of the tenant carries; nil when the operator records none.
	Storage         func(tenant string) (StorageKeys, error)
	DeliveryCeiling int32
	LockCeilingMS   int64
}

// Bundle is a host's or receiver's Kafka identity, as the operator writes it, and Storage the tenant's S3 key pair,
// which only a host bundle carries. The broker is trusted through the holder's system roots: a bundle carries no CA.
type Bundle struct {
	Broker    string      `yaml:"broker"`
	Principal string      `yaml:"principal"`
	Password  string      `yaml:"password"`
	Enrolment string      `yaml:"enrolment,omitempty"`
	Storage   StorageKeys `yaml:"storage,omitempty"`
}

// StorageKeys is a tenant's S3 access key and secret key, which the operator records once and every host bundle of
// the tenant carries. Both are plain strings, so a bundle stays readable; a zero StorageKeys is no pair.
type StorageKeys struct {
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
}

// SpanCommands are the commands marker names a root span after, "operator <command>": the fixed set a reader of
// the trace topics matches span names against.
var SpanCommands = []string{"check", "pool apply", "receiver provision", "receiver reconfigure", "receiver reissue", "receiver remove",
	"request approve", "request reject", "tenant add", "tenant host add", "tenant host refresh", "tenant host remove",
	"tenant host reset", "tenant pool add", "tenant pool remove", "tenant remove"}

// marker is the root span of an operator command. names are the command's arguments as identity attributes; each is
// attached only once it passes validateNames, the check every command applies, so an invalid argument the command
// refuses reaches no span, on the failure path or any other.
func (service *Service) marker(ctx context.Context, command string, names ...attribute.KeyValue) (context.Context, trace.Span) {
	if !service.Tracing.Enabled() {
		return ctx, noopSpan
	}
	valid := make([]attribute.KeyValue, 0, len(names))
	for _, name := range names {
		if validateNames(name.Value.AsString()) == nil {
			valid = append(valid, name)
		}
	}
	return service.Tracing.Root(ctx, "operator "+command, trace.SpanKindInternal, valid...)
}

var noopSpan trace.Span = noop.Span{}

// ended ends a command's span, failed with the class of *err when the command returned one.
func ended(span trace.Span, err *error) {
	if *err != nil {
		telemetry.Fail(span, commandClass(*err))
	}
	span.End()
}

// revoked ends a revocation's span, failed with the class of the first step that failed; the error travels in the
// result, not a return.
func revoked(span trace.Span, result *RevocationResult) {
	for _, step := range result.Steps {
		if step.Err != nil {
			telemetry.Fail(span, commandClass(step.Err))
			break
		}
	}
	span.End()
}

// commandClass is the fixed class of a failed operator command, from a closed set, never its text.
func commandClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return telemetry.ClassCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return telemetry.ClassTimeout
	}
	return telemetry.ClassError
}

// Bundle is the bundle service writes for principal with password at broker.
func (service *Service) Bundle(broker, principal, password string) Bundle {
	return Bundle{Broker: broker, Principal: principal, Password: password}
}

// tenantStorage is the storage keys the operator recorded for tenant: zero without any, or without a record of them.
func (service *Service) tenantStorage(tenant string) (StorageKeys, error) {
	if service.Storage == nil {
		return StorageKeys{}, nil
	}
	return service.Storage(tenant)
}

// hostBundle is the bundle a host of tenant holds now: the operator's broker, the principal and password, and the
// tenant's storage keys.
func (service *Service) hostBundle(principal, password, enrolment string, storage StorageKeys) Bundle {
	bundle := service.Bundle(service.Broker, principal, password)
	bundle.Enrolment = enrolment
	bundle.Storage = storage
	return bundle
}

// DecodeYAML decodes encoded into value, refusing unknown fields. An error names only the lines it found, since the
// decoder quotes the text and a credential pasted in the wrong place is still a credential.
func DecodeYAML(encoded []byte, value any) error {
	decoder := yaml.NewDecoder(bytes.NewReader(encoded))
	decoder.KnownFields(true)
	if err := decoder.Decode(value); err != nil {
		lines := strings.Join(yamlLine.FindAllString(err.Error(), -1), ", ")
		if lines == "" {
			return errors.New("not valid YAML")
		}
		return fmt.Errorf("invalid or unknown field at %s", lines)
	}
	return nil
}

// ErrBundleCA is a bundle that carries the ca earlier operators wrote: no release reads it, and the operator reissues
// the bundle.
var ErrBundleCA = errors.New("ca is no longer read; reissue this bundle")

// ReadBundle reads the bundle at path, refusing a ca, by name, unknown fields, a missing broker, principal or password,
// and a storage block missing either key.
func ReadBundle(path string) (Bundle, error) {
	encoded, err := os.ReadFile(path)
	if err != nil {
		return Bundle{}, fmt.Errorf("read bundle: %w", err)
	}
	if RemovedKey(encoded, "ca") {
		return Bundle{}, fmt.Errorf("%s: %w", path, ErrBundleCA)
	}
	var bundle Bundle
	if err := DecodeYAML(encoded, &bundle); err != nil {
		return Bundle{}, fmt.Errorf("decode bundle: %w", err)
	}
	if bundle.Broker == "" || bundle.Principal == "" || bundle.Password == "" {
		return Bundle{}, errors.New("bundle requires broker, principal and password")
	}
	if err := bundle.Storage.check(); bundle.Storage != (StorageKeys{}) && err != nil {
		return Bundle{}, fmt.Errorf("bundle %w", err)
	}
	return bundle, nil
}

// check is why keys is not a usable pair: either key missing. The message names no value.
func (keys StorageKeys) check() error {
	if keys.AccessKey == "" || keys.SecretKey == "" {
		return errors.New("storage requires access_key and secret_key")
	}
	return nil
}

// ReadStorageKeys reads the storage keys file at path, refusing unknown fields and a pair missing either key.
func ReadStorageKeys(path string) (StorageKeys, error) {
	encoded, err := os.ReadFile(path)
	if err != nil {
		return StorageKeys{}, fmt.Errorf("read storage keys: %w", err)
	}
	var keys StorageKeys
	if err := DecodeYAML(encoded, &keys); err != nil {
		return StorageKeys{}, fmt.Errorf("decode storage keys: %w", err)
	}
	if err := keys.check(); err != nil {
		return StorageKeys{}, fmt.Errorf("%s: %w", path, err)
	}
	return keys, nil
}

// ReplaceStorageKeys writes keys to the file at path, mode 0600, replacing any file there: a temporary file beside it
// is filled, synced and renamed over it, so a failed write keeps the pair the file held.
func ReplaceStorageKeys(path string, keys StorageKeys) (err error) {
	if err := keys.check(); err != nil {
		return err
	}
	file, err := createBundle(path, true)
	if err != nil {
		return err
	}
	defer closeBundle(file, &err)
	encoded, err := yaml.Marshal(keys)
	if err != nil {
		return err
	}
	_, err = writeFile(file.File, encoded)
	return err
}

// BundleKafkaOpts are KafkaOpts for bundle's principal.
func BundleKafkaOpts(bundle Bundle, roots *x509.CertPool) ([]kgo.Opt, error) {
	return KafkaOpts(bundle.Broker, bundle.Principal, bundle.Password, roots)
}

// ErrNoCertificate is a ca_cert from which Go appends no certificate: the value is set, and is not PEM Go reads.
var ErrNoCertificate = errors.New("holds no certificate")

// RootPool is the pool every TLS connection wherry makes verifies against: the system roots, SystemCertPool's error
// returned as it is, plus the certificates of caCert when it is set. Go verifies through the platform first and the
// added certificates after, so caCert adds to the machine's trust and replaces none of it.
func RootPool(caCert string) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil {
		return nil, err
	}
	if caCert == "" {
		return pool, nil
	}
	if !pool.AppendCertsFromPEM([]byte(caCert)) {
		return nil, ErrNoCertificate
	}
	return pool, nil
}

// ConfigRootPool is RootPool for the ca_cert of the configuration at path, whose error names the key and the file, never
// the value.
func ConfigRootPool(path, caCert string) (*x509.CertPool, error) {
	pool, err := RootPool(caCert)
	if errors.Is(err, ErrNoCertificate) {
		return nil, fmt.Errorf("ca_cert in %s %w", path, err)
	}
	return pool, err
}

// RemovedKey reports whether encoded, a YAML mapping, names key at its top level: a field no release reads, which a
// strict decode would otherwise report as an unknown field at a line. Text that is no mapping names nothing.
func RemovedKey(encoded []byte, key string) bool {
	var mapping map[string]any
	if yaml.Unmarshal(encoded, &mapping) != nil {
		return false
	}
	_, found := mapping[key]
	return found
}

// RefuseCAFile is why the configuration at path, encoded, is refused when it keeps the ca_file earlier releases read:
// the CA's PEM goes in ca_cert. Nil when it names none.
func RefuseCAFile(path string, encoded []byte) error {
	if !RemovedKey(encoded, "ca_file") {
		return nil
	}
	return fmt.Errorf("%s: ca_file is now ca_cert", path)
}

// unknownAuthority reports whether err is a connection the broker's certificate failed because it chains to no CA the
// connection trusts. crypto/tls wraps every verification failure in a CertificateVerificationError, which franz-go's
// dial error wraps in turn; inside it Go's own verifier gives x509.UnknownAuthorityError, while the platform verifier
// of macOS and Windows, which runs alone when no certificate was added to the system roots, gives a plain error for
// most of its codes. So the wrapper is the signal, and only a name mismatch or an invalid certificate, an expired one
// among them, which no CA would mend, keep Go's text.
func unknownAuthority(err error) bool {
	var verification *tls.CertificateVerificationError
	if !errors.As(err, &verification) {
		return false
	}
	var hostname x509.HostnameError
	var invalid x509.CertificateInvalidError
	return !errors.As(verification.Err, &hostname) && !errors.As(verification.Err, &invalid)
}

// CASetting is where a role's ca_cert lives, carried from where the configuration was loaded to where an unknown
// authority is explained: File, the configuration file, and Set, whether it holds a value. The value itself travels
// nowhere near a message.
type CASetting struct {
	File string
	Set  bool
	// Also is what the hint adds after naming File, for a configuration that runs without a file today: what else a
	// new file at File must hold. Empty for a file that exists.
	Also string
}

// explainedError is an explanation ExplainUnknownAuthority made, so a second pass on the way out of a command leaves it
// as it is.
type explainedError struct{ err error }

func (e *explainedError) Error() string { return e.err.Error() }
func (e *explainedError) Unwrap() error { return e.err }

// ExplainUnknownAuthority replaces err, when unknownAuthority, with what failed and the one remedy, keeping err at the
// end: with ca's File holding no ca_cert, install the CA in the machine's trust store or set ca_cert there, with ca's
// Also after it; with one set, the certificate is signed neither by the trust store nor by that CA, so no key is asked
// for that is already set. Any other err, an explanation already made among them, is returned as it is.
func ExplainUnknownAuthority(err error, ca CASetting) error {
	var explained *explainedError
	if !unknownAuthority(err) || errors.As(err, &explained) {
		return err
	}
	if ca.Set {
		return &explainedError{fmt.Errorf("cannot verify the broker's certificate: it is signed neither by this machine's trust store nor by the CA in ca_cert in %s (%w)", ca.File, err)}
	}
	also := ""
	if ca.Also != "" {
		also = "; " + ca.Also
	}
	return &explainedError{fmt.Errorf("cannot verify the broker's certificate: install the CA that signed it in this machine's trust store, or set ca_cert in %s%s (%w)", ca.File, also, err)}
}

var yamlLine = regexp.MustCompile(`line \d+`)

// ScramSHA512 and ScramSHA256 are the Kafka names of the SCRAM mechanisms a super user may log in with; every principal
// wherry issues uses ScramSHA512.
const (
	ScramSHA512 = "SCRAM-SHA-512"
	ScramSHA256 = "SCRAM-SHA-256"
)

// KafkaOpts are the options of a TLS and SCRAM-SHA-512 connection to broker as user, verifying the broker against
// roots, RootPool's; nil is the system roots alone. A trailing line break, as a password file ends with, is not part of
// password, and nothing else is no password.
func KafkaOpts(broker, user, password string, roots *x509.CertPool) ([]kgo.Opt, error) {
	return kafkaOpts(broker, user, password, roots, scram.Auth.AsSha512Mechanism)
}

// SuperUserKafkaOpts is KafkaOpts for a Kafka super user that logs in with mechanism, ScramSHA512 or ScramSHA256.
func SuperUserKafkaOpts(broker, user, password, mechanism string, roots *x509.CertPool) ([]kgo.Opt, error) {
	switch mechanism {
	case ScramSHA512:
		return kafkaOpts(broker, user, password, roots, scram.Auth.AsSha512Mechanism)
	case ScramSHA256:
		return kafkaOpts(broker, user, password, roots, scram.Auth.AsSha256Mechanism)
	}
	return nil, fmt.Errorf("the super user's mechanism is %s or %s", ScramSHA512, ScramSHA256)
}

// kafkaOpts holds the one tls.Config of every Kafka connection wherry makes.
func kafkaOpts(broker, user, password string, roots *x509.CertPool, mechanism func(scram.Auth) sasl.Mechanism) ([]kgo.Opt, error) {
	password = strings.TrimRight(password, "\r\n")
	if password == "" {
		return nil, errors.New("password is empty")
	}
	// Brokers that answer ApiVersions at v4 at most refuse v5, the default, at a round trip per broker per client.
	versions := kversion.Stable()
	versions.SetMaxKeyVersion(18, 4)
	return []kgo.Opt{
		kgo.SeedBrokers(broker),
		kgo.DialTLSConfig(&tls.Config{RootCAs: roots}),
		kgo.SASL(mechanism(scram.Auth{User: user, Pass: password})),
		kgo.DisableClientMetrics(),
		kgo.MaxVersions(versions),
	}, nil
}

// PoolApply records terms for pool and converges its topics and share group: an absent pool is created, a present one
// with other terms is updated, and one with the same terms has its missing topics completed. With dryRun it makes the
// checks and writes nothing. Each agent named by a usable credential catalog id first gets the credentials its entry
// derives (Expand); the terms recorded are the expanded ones.
func (service *Service) PoolApply(ctx context.Context, pool string, terms Terms, dryRun bool) error {
	_, err := service.PoolApplied(ctx, pool, terms, dryRun)
	return err
}

// PoolApplied is PoolApply returning what it did, or with dryRun would do: created for an absent pool, configured for
// other terms, and unchanged for the same terms, whose missing topics it completes.
func (service *Service) PoolApplied(ctx context.Context, pool string, terms Terms, dryRun bool) (string, error) {
	action := ""
	err := service.poolApply(ctx, pool, terms, dryRun, &action)
	return action, err
}

func (service *Service) poolApply(ctx context.Context, pool string, terms Terms, dryRun bool, action *string) (err error) {
	ctx, span := service.marker(ctx, "pool apply", telemetry.AttrPool.String(pool))
	defer ended(span, &err)
	if err := validateNames(pool); err != nil {
		return err
	}
	c, err := catalog.Embedded()
	if err != nil {
		return err
	}
	terms, err = Expand(terms, c)
	if err != nil {
		return err
	}
	effective := withDefaults(terms)
	// The record holds the quota defaults, since validateTerms refuses a recorded 0 on load.
	terms.ProducerByteRate, terms.RequestPercentage = effective.ProducerByteRate, effective.RequestPercentage
	if err := validateTerms(effective); err != nil {
		return err
	}
	retention, err := poolRetention(effective)
	if err != nil {
		return err
	}
	// A run's presigned URLs must last from submit to its end and the upload grace after it.
	if effective.Storage != nil && effective.StartByLimitMS+MaxRunDurationMS+Millis(UploadGrace.Milliseconds()) > Millis(MaxPresign.Milliseconds()) {
		return errors.New("start_by_limit plus the 6h run cap and the 10m upload grace exceeds 7 days, the longest an S3 SigV4 presigned URL lasts")
	}
	if service.DeliveryCeiling == 0 {
		ceiling, err := service.brokerSetting(ctx, "group.share.max.delivery.count.limit", func(a, b int64) int64 { return min(a, b) })
		if err != nil {
			return err
		}
		service.DeliveryCeiling = int32(ceiling)
	}
	if effective.DeliveryLimit > service.DeliveryCeiling {
		return fmt.Errorf("delivery limit exceeds broker ceiling %d", service.DeliveryCeiling)
	}
	// The broker refuses the share group's lock duration only once the terms are recorded.
	if service.LockCeilingMS == 0 {
		if service.LockCeilingMS, err = service.brokerSetting(ctx, "group.share.max.record.lock.duration.ms", func(a, b int64) int64 { return min(a, b) }); err != nil {
			return err
		}
	}
	if int64(effective.LockDurationMS) > service.LockCeilingMS {
		return fmt.Errorf("lock_duration %s exceeds the broker's group.share.max.record.lock.duration.ms %s", effective.LockDuration(), time.Duration(service.LockCeilingMS)*time.Millisecond)
	}
	current, err := service.loadPoolState(ctx, dryRun)
	if err != nil {
		return err
	}
	_, exists := current.Pools[pool]
	if exists {
		if err := strandedReceivers(current, pool, terms); err != nil {
			return err
		}
	}
	if !dryRun {
		if err := service.configureTopics(ctx, feedConfigs, tenantFeeds(current)...); err != nil {
			return err
		}
	}
	// A dry run measures each feed at the limit the update would raise it to.
	if terms.RecordLimit, err = service.checkLimits(ctx, current, pool, dryRun); err != nil {
		return err
	}
	// The same terms at the same record limit again complete an apply that failed after recording them.
	recorded := current.Pools[pool]
	update := exists && (!sameTerms(recorded, terms) || recorded.RecordLimit != terms.RecordLimit)
	switch {
	case !exists:
		*action = "created"
	case update:
		*action = "configured"
	default:
		*action = "unchanged"
	}
	if err := service.checkPoolFeedsRetention(ctx, current, pool, retention.feed); err != nil {
		return err
	}
	tasks, err := service.taskTopics(ctx, pool)
	if err != nil {
		return err
	}
	if dryRun {
		return service.onePartition(ctx, true, append(tasks, PoolEventsTopic(pool))...)
	}
	// Every recorded profile of a receiver whose membership has not ended has its signature topic, recreated here when it
	// was deleted, before the record and before the no-update path; a new pool has no receivers.
	if exists {
		if err := service.createTaskTopics(ctx, retention.tasks, signatureTopics(current, pool)...); err != nil {
			return err
		}
	}
	// Terms with a longer start_by_limit take effect only once the retention they need has.
	if update {
		if err := service.poolTopics(ctx, current, pool, retention.tasks); err != nil {
			return err
		}
	} else if err := service.onePartition(ctx, true, append(tasks, PoolEventsTopic(pool))...); err != nil {
		return err
	}
	// A recorded pool always has its receivers topic, which readers of the record expect. Pool names hold no dots, so the
	// topic cannot collide with another derived name before CheckNames accepts the record.
	if err := service.createTopicsWith(ctx, receiversConfigs, PoolReceiversTopic(pool)); err != nil {
		return err
	}
	// A topic created with older configs converges on the next apply.
	if err := service.configureTopics(ctx, receiversConfigs, PoolReceiversTopic(pool)); err != nil {
		return err
	}
	state := current
	if update || !exists {
		record := Record{Kind: "pool", Pool: pool, Terms: &terms}
		if state, err = service.appendChecked(ctx, []byte("pool."+pool), record); err != nil {
			return err
		}
	}
	// Once the record is appended, a failure still converges.
	err = func() error {
		// A new pool's topics are created only once CheckNames has accepted its record.
		if !update {
			if err := service.poolTopics(ctx, state, pool, retention.tasks); err != nil {
				return err
			}
		}
		if err := service.createTopicsWith(ctx, custodianConfigs, CustodianTopic(pool)); err != nil {
			return err
		}
		if err := service.configureTopics(ctx, custodianConfigs, CustodianTopic(pool)); err != nil {
			return err
		}
		return service.configureGroup(ctx, pool, effective)
	}()
	return errors.Join(err, service.converge(ctx))
}

// loadPoolState is the recorded state, creating wherry.operator unless dryRun: a dry run changes nothing, and an absent
// wherry.operator records nothing.
func (service *Service) loadPoolState(ctx context.Context, dryRun bool) (State, error) {
	if !dryRun {
		if err := service.createTopics(ctx, "-1", OperatorTopic); err != nil {
			return State{}, err
		}
		return service.LoadState(ctx)
	}
	request := kmsg.NewPtrMetadataRequest()
	requested := kmsg.NewMetadataRequestTopic()
	requested.Topic = kmsg.StringPtr(OperatorTopic)
	request.Topics = append(request.Topics, requested)
	response, err := request.RequestWith(ctx, service.Operator)
	if err != nil {
		return State{}, err
	}
	if len(response.Topics) == 1 && response.Topics[0].ErrorCode == kerr.UnknownTopicOrPartition.Code {
		return NewState(), nil
	}
	return service.LoadState(ctx)
}

// poolTopics creates pool's events topic and converges it and every task topic under the pool's prefix, and its live
// receivers' progress topics, on their configs.
func (service *Service) poolTopics(ctx context.Context, state State, pool string, retentionMS int64) error {
	if err := service.createTopics(ctx, strconv.FormatInt(retentionMS, 10), PoolEventsTopic(pool)); err != nil {
		return err
	}
	tasks, err := service.taskTopics(ctx, pool)
	if err != nil {
		return err
	}
	// The events topic comes last, so it keeps at least the greatest task topic's retention.
	if err := service.convergeTaskTopics(ctx, retentionMS, append(tasks, PoolEventsTopic(pool))...); err != nil {
		return err
	}
	return service.progressTopics(ctx, state, pool)
}

// createTaskTopics creates task topics, as poolTopics creates the events topic, and converges them on their configs.
func (service *Service) createTaskTopics(ctx context.Context, retentionMS int64, topics ...string) error {
	if len(topics) == 0 {
		return nil
	}
	if err := service.createTopics(ctx, strconv.FormatInt(retentionMS, 10), topics...); err != nil {
		return err
	}
	return service.convergeTaskTopics(ctx, retentionMS, topics...)
}

// convergeTaskTopics refuses any of topics without one partition, raises their retention to retentionMS, each topic's
// at least the one before it, and sets poolConfigs.
func (service *Service) convergeTaskTopics(ctx context.Context, retentionMS int64, topics ...string) error {
	if err := service.onePartition(ctx, false, topics...); err != nil {
		return err
	}
	if err := service.configureTopicRetention(ctx, retentionMS, topics...); err != nil {
		return err
	}
	return service.configureTopics(ctx, poolConfigs, topics...)
}

// taskTopics lists pool's task topics on the broker.
func (service *Service) taskTopics(ctx context.Context, pool string) ([]string, error) {
	return PoolTaskTopics(ctx, kadm.NewClient(service.Operator), pool)
}

// signatureTopics are the signature topics of every recorded profile of pool's receivers whose membership has not ended,
// sorted.
func signatureTopics(state State, pool string) []string {
	var topics []string
	for receiver, config := range state.Receivers {
		if config.Pool == pool && !state.Ended[ReceiverPrincipal(receiver)] {
			topics = append(topics, profileTopics(config)...)
		}
	}
	slices.Sort(topics)
	return slices.Compact(topics)
}

// profileTopics are the signature topics of config's profiles, sorted.
func profileTopics(config ReceiverConfig) []string {
	var topics []string
	for _, profile := range config.Profiles {
		topics = append(topics, SignatureTopic(config.Pool, profile.Agent, profile.Labels))
	}
	slices.Sort(topics)
	return slices.Compact(topics)
}

// strandedReceivers refuses terms for pool under which a live receiver's recorded configuration fails ValidateConfig,
// naming each receiver and profile that fails and why.
func strandedReceivers(state State, pool string, terms Terms) error {
	var failures []error
	for _, receiver := range slices.Sorted(maps.Keys(state.Receivers)) {
		config := state.Receivers[receiver]
		if config.Pool != pool || state.Ended[ReceiverPrincipal(receiver)] {
			continue
		}
		for _, profile := range config.Profiles {
			single := config
			single.Profiles = []ProfileSettings{profile}
			if err := ValidateConfig(single, terms); err != nil {
				failures = append(failures, fmt.Errorf("receiver %s plugin %s profile %s: %w", receiver, profile.Plugin, profile.Name, err))
			}
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("pool terms would strand live receivers: %w", errors.Join(failures...))
	}
	return nil
}

// sameTerms reports whether terms are recorded's but for the record limit, read from the broker by apply --pool.
func sameTerms(recorded, terms Terms) bool {
	terms = withDefaults(terms)
	terms.RecordLimit = recorded.RecordLimit
	a, errA := json.Marshal(recorded)
	b, errB := json.Marshal(terms)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}

// ReceiverCheck makes ReceiverAdd's checks of config and returns it as the record would hold it, writing nothing.
func (service *Service) ReceiverCheck(ctx context.Context, config ReceiverConfig) (ReceiverConfig, error) {
	state, err := service.LoadState(ctx)
	if err != nil {
		return ReceiverConfig{}, err
	}
	if _, exists := state.Receivers[config.Receiver]; exists {
		return ReceiverConfig{}, errors.New("receiver exists")
	}
	terms, ok := state.Pools[config.Pool]
	if !ok {
		return ReceiverConfig{}, errors.New("receiver names unknown pool")
	}
	if err := ValidateConfig(config, terms); err != nil {
		return ReceiverConfig{}, err
	}
	return asRecorded(Record{Kind: "receiver", Pool: config.Pool, Receiver: config.Receiver, Config: &config})
}

// ReceiverAdd provisions config's receiver and writes its bundle, naming broker, to bundlePath.
func (service *Service) ReceiverAdd(ctx context.Context, config ReceiverConfig, broker, bundlePath string) (err error) {
	ctx, span := service.marker(ctx, "receiver provision", telemetry.AttrReceiver.String(config.Receiver), telemetry.AttrPool.String(config.Pool))
	defer ended(span, &err)
	bundle, err := createBundle(bundlePath, false)
	if err != nil {
		return err
	}
	defer closeBundle(bundle, &err)
	if _, err := service.ReceiverCheck(ctx, config); err != nil {
		return err
	}
	record := Record{Kind: "receiver", Pool: config.Pool, Receiver: config.Receiver, Config: &config}
	state, _, err := service.planRecord(ctx, record)
	if err != nil {
		return err
	}
	password, err := service.upsertUser(ctx, ReceiverPrincipal(config.Receiver))
	if err != nil {
		return err
	}
	if err := service.createTopics(ctx, "-1", ReceiverTopic(config.Receiver)); err != nil {
		return err
	}
	if err := service.progressTopics(ctx, state, config.Pool); err != nil {
		return err
	}
	// The record never precedes its profiles' signature topics.
	if err := service.receiverTaskTopics(ctx, state, config); err != nil {
		return err
	}
	// A live peer that reads the record before it may read the new receiver's topics exits (agb-yk39).
	if err := service.reconcileACLs(ctx, state); err != nil {
		return err
	}
	if _, err := service.appendChecked(ctx, []byte(config.Receiver), record); err != nil {
		return err
	}
	if err := service.converge(ctx); err != nil {
		return err
	}
	return writeBundle(bundle, service.Bundle(broker, ReceiverPrincipal(config.Receiver), password))
}

// ReceiverReissue gives a live receiver a new password and writes its bundle, naming broker, to bundlePath, replacing
// any file there. Its configuration record is untouched; Kafka keeps one SCRAM credential per user, so the old password
// stops working.
func (service *Service) ReceiverReissue(ctx context.Context, receiver, broker, bundlePath string) (err error) {
	ctx, span := service.marker(ctx, "receiver reissue", telemetry.AttrReceiver.String(receiver))
	defer ended(span, &err)
	state, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if _, ok := state.Receivers[receiver]; !ok || state.Ended[ReceiverPrincipal(receiver)] {
		return errors.New("no live receiver by that name")
	}
	principal := ReceiverPrincipal(receiver)
	return service.reissue(ctx, principal, bundlePath, func(password string) Bundle { return service.Bundle(broker, principal, password) })
}

// reissue gives principal a new password and writes its bundle, bundle's for that password, to bundlePath, replacing
// any file there. Once the password changes, a failure leaves the old bundle, which no longer works.
func (service *Service) reissue(ctx context.Context, principal, bundlePath string, bundle func(password string) Bundle) (err error) {
	rotated := false
	defer func() {
		if err != nil && rotated {
			err = fmt.Errorf("%w: %s has a new password, so its old bundle no longer works; run the command with --force again to write a new bundle", err, principal)
		}
	}()
	file, err := createBundle(bundlePath, true)
	if err != nil {
		return err
	}
	defer closeBundle(file, &err)
	password, err := service.upsertUser(ctx, principal)
	if err != nil {
		return err
	}
	rotated = true
	state, err := service.converged(ctx)
	if err != nil {
		return err
	}
	// A concurrent removal's end record deleted the new password.
	if state.Ended[principal] {
		rotated = false
		return fmt.Errorf("%s cannot return after its membership end", principal)
	}
	return writeBundle(file, bundle(password))
}

// ReceiverUpdate records a new configuration for an existing receiver in its
// pool and returns it as recorded. The principal, its password and the bundle
// are untouched; the receiver exits on the new record and its platform restarts
// it. With dryRun it writes nothing and returns the configuration as the record
// would hold it.
func (service *Service) ReceiverUpdate(ctx context.Context, config ReceiverConfig, dryRun bool) (ReceiverConfig, error) {
	recorded, _, err := service.ReceiverUpdated(ctx, config, dryRun)
	return recorded, err
}

// ReceiverUpdated is ReceiverUpdate also returning whether the record differs from the one it replaces, as the receiver
// compares them.
func (service *Service) ReceiverUpdated(ctx context.Context, config ReceiverConfig, dryRun bool) (recorded ReceiverConfig, changed bool, err error) {
	ctx, span := service.marker(ctx, "receiver reconfigure", telemetry.AttrReceiver.String(config.Receiver), telemetry.AttrPool.String(config.Pool))
	defer ended(span, &err)
	state, err := service.LoadState(ctx)
	if err != nil {
		return ReceiverConfig{}, false, err
	}
	current, ok := state.Receivers[config.Receiver]
	if !ok || state.Ended[ReceiverPrincipal(config.Receiver)] {
		return ReceiverConfig{}, false, errors.New("no live receiver by that name")
	}
	config.Pool = current.Pool
	if err := ValidateConfig(config, state.Pools[config.Pool]); err != nil {
		return ReceiverConfig{}, false, err
	}
	record := Record{Kind: "receiver", Pool: config.Pool, Receiver: config.Receiver, Config: &config}
	if recorded, err = asRecorded(record); err != nil {
		return ReceiverConfig{}, false, err
	}
	changed = !reflect.DeepEqual(current, recorded)
	if !dryRun {
		if err := service.receiverTaskTopics(ctx, state, config); err != nil {
			return ReceiverConfig{}, false, err
		}
		if state, err = service.appendChecked(ctx, []byte(config.Receiver), record); err != nil {
			return ReceiverConfig{}, false, err
		}
		return state.Receivers[config.Receiver], changed, service.converge(ctx)
	}
	return recorded, changed, nil
}

// receiverTaskTopics creates the signature topics of config's profiles with its pool's recorded retention.
func (service *Service) receiverTaskTopics(ctx context.Context, state State, config ReceiverConfig) error {
	retention, err := poolRetention(withDefaults(state.Pools[config.Pool]))
	if err != nil {
		return err
	}
	return service.createTaskTopics(ctx, retention.tasks, profileTopics(config)...)
}

// asRecorded is record's configuration as a reader of the encoded record would decode it.
func asRecorded(record Record) (ReceiverConfig, error) {
	encoded, err := EncodeRecord(record)
	if err != nil {
		return ReceiverConfig{}, err
	}
	decoded, err := DecodeRecord(encoded)
	if err != nil {
		return ReceiverConfig{}, err
	}
	return *decoded.Config, nil
}

// ErrHostExists is HostAdd's refusal of a host already recorded.
var ErrHostExists = errors.New("host exists")

// HostAdd provisions host in tenant and writes its bundle to bundlePath, carrying the tenant's storage keys when recorded.
func (service *Service) HostAdd(ctx context.Context, tenant, host, bundlePath string) (err error) {
	ctx, span := service.marker(ctx, "tenant host add", telemetry.AttrTenant.String(tenant), telemetry.AttrHost.String(host))
	defer ended(span, &err)
	bundle, err := createBundle(bundlePath, false)
	if err != nil {
		return err
	}
	defer closeBundle(bundle, &err)
	if err := service.createTopics(ctx, "-1", OperatorTopic); err != nil {
		return err
	}
	current, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if err := current.LiveTenant(tenant); err != nil {
		return err
	}
	// The keys are read before anything changes in Kafka, so a keys file that cannot be read leaves no host without a
	// bundle.
	storage, err := service.tenantStorage(tenant)
	if err != nil {
		return err
	}
	principal := TenantPrincipal(tenant, host)
	switch _, exists := current.Hosts[principal]; {
	case current.Ended[principal]:
		return errors.New("host cannot return after its membership end")
	case current.Revoking[principal]:
		return errors.New("host is being removed; run remove --host again")
	case exists:
		return ErrHostExists
	}
	enrolment, err := CredentialID()
	if err != nil {
		return err
	}
	record := Record{Kind: "host", Tenant: tenant, Host: host, Enrolment: enrolment}
	// A host recorded before its topics and credential exist fails every later check, so they are made first.
	if _, _, err := service.planRecord(ctx, record); err != nil {
		return err
	}
	if err := service.createTopics(ctx, "-1", HostTopic(tenant, host)); err != nil {
		return err
	}
	password, err := service.upsertUser(ctx, principal)
	if err != nil {
		return err
	}
	state, err := service.appendChecked(ctx, []byte(tenant+"."+host), record)
	if err != nil {
		return err
	}
	if err := service.converge(ctx); err != nil {
		return err
	}
	if err := service.applyQuota(ctx, state, tenant, principal); err != nil {
		return err
	}
	return writeBundle(bundle, service.hostBundle(principal, password, enrolment, storage))
}

// HostRefresh rewrites the kept bundle at bundlePath of host in tenant with the operator's broker and the tenant's
// storage keys, keeping the principal and password, and reports whether it changed, a current bundle being left so a
// refresh reruns; it refuses an absent, revoking or ended host, a missing bundle or one carrying a ca, which --force
// reissues, and another principal's bundle.
func (service *Service) HostRefresh(ctx context.Context, tenant, host, bundlePath string) (changed bool, err error) {
	ctx, span := service.marker(ctx, "tenant host refresh", telemetry.AttrTenant.String(tenant), telemetry.AttrHost.String(host))
	defer ended(span, &err)
	state, err := service.LoadState(ctx)
	if err != nil {
		return false, err
	}
	if err := state.LiveTenant(tenant); err != nil {
		return false, err
	}
	principal := TenantPrincipal(tenant, host)
	if _, exists := state.Hosts[principal]; !exists {
		return false, errors.New("no host by that name")
	}
	if state.Ended[principal] {
		return false, errors.New("host cannot return after its membership end")
	}
	if state.Revoking[principal] {
		return false, errors.New("host is revoking")
	}
	kept, err := ReadBundle(bundlePath)
	if errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("%s does not exist; revoke --tenant %s --host %s gives the host a new password and bundle", bundlePath, tenant, host)
	} else if errors.Is(err, ErrBundleCA) {
		return false, fmt.Errorf("%w; revoke --tenant %s --host %s gives the host a new password and bundle", err, tenant, host)
	} else if err != nil {
		return false, err
	}
	if kept.Principal != principal {
		return false, fmt.Errorf("%s is the bundle of %s, not of %s", bundlePath, kept.Principal, principal)
	}
	storage, err := service.tenantStorage(tenant)
	if err != nil {
		return false, err
	}
	refreshed := service.hostBundle(principal, kept.Password, kept.Enrolment, storage)
	if refreshed == kept {
		return false, nil
	}
	return true, ReplaceBundle(bundlePath, refreshed)
}

func (service *Service) TenantPoolAdd(ctx context.Context, tenant, pool string) (err error) {
	ctx, span := service.marker(ctx, "tenant pool add", telemetry.AttrTenant.String(tenant), telemetry.AttrPool.String(pool))
	defer ended(span, &err)
	current, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if err := current.LiveTenant(tenant); err != nil {
		return err
	}
	if current.Entitlements[tenant][pool] {
		return service.convergeTenantQuotas(ctx, current, tenant)
	}
	terms, ok := current.Pools[pool]
	if !ok {
		return errors.New("entitlement names unknown pool")
	}
	if current.Entitlements[tenant] == nil {
		current.Entitlements[tenant] = map[string]bool{}
	}
	current.Entitlements[tenant][pool] = true
	if _, err := service.checkLimits(ctx, current, pool, false); err != nil {
		return err
	}
	retention, err := poolRetention(terms)
	if err != nil {
		return err
	}
	if err := service.checkPoolFeedsRetention(ctx, current, pool, retention.feed); err != nil {
		return err
	}
	record := Record{Kind: "entitlement", Tenant: tenant, Pool: pool}
	state, err := service.appendChecked(ctx, []byte("entitlement."+tenant+"."+pool), record)
	if err != nil {
		return err
	}
	return service.convergeTenantQuotas(ctx, state, tenant)
}

func (service *Service) TenantAdd(ctx context.Context, tenant string) (err error) {
	ctx, span := service.marker(ctx, "tenant add", telemetry.AttrTenant.String(tenant))
	defer ended(span, &err)
	record := Record{Kind: "tenant", Tenant: tenant}
	if _, _, err := service.planRecord(ctx, record); err != nil {
		return err
	}
	if err := service.tenantTopics(ctx, tenant); err != nil {
		return err
	}
	if err := service.traceTopics(ctx, telemetry.TraceTopic(tenant)); err != nil {
		return err
	}
	if _, err := service.appendChecked(ctx, []byte("tenant."+tenant), record); err != nil {
		return err
	}
	return service.converge(ctx)
}

func (service *Service) TenantPoolRemove(ctx context.Context, tenant, pool string) (err error) {
	ctx, span := service.marker(ctx, "tenant pool remove", telemetry.AttrTenant.String(tenant), telemetry.AttrPool.String(pool))
	defer ended(span, &err)
	state, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if err := state.LiveTenant(tenant); err != nil {
		return err
	}
	if state.Entitlements[tenant][pool] {
		state, err = service.appendChecked(ctx, []byte("end.entitlement."+tenant+"."+pool), Record{Kind: "end", Tenant: tenant, Pool: pool})
		if err != nil {
			return err
		}
	}
	return service.convergeTenantQuotas(ctx, state, tenant)
}

func (service *Service) convergeTenantQuotas(ctx context.Context, state State, tenant string) error {
	if err := service.converge(ctx); err != nil {
		return err
	}
	return service.tenantQuotas(ctx, state, tenant)
}

func (service *Service) tenantQuotas(ctx context.Context, state State, tenant string) error {
	for principal, host := range state.Hosts {
		if host.Tenant == tenant && !state.Ended[principal] {
			if err := service.applyQuota(ctx, state, tenant, principal); err != nil {
				return err
			}
		}
	}
	return nil
}

func (service *Service) Check(ctx context.Context) (err error) {
	ctx, span := service.marker(ctx, "check")
	defer ended(span, &err)
	state, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if err := state.CheckNames(); err != nil {
		return err
	}
	for receiver, config := range state.Receivers {
		if err := ValidateConfig(config, state.Pools[config.Pool]); err != nil {
			return fmt.Errorf("receiver %s: %w", receiver, err)
		}
	}
	for pool := range state.Pools {
		if _, err := service.checkLimits(ctx, state, pool, false); err != nil {
			return fmt.Errorf("pool %s: %w", pool, err)
		}
	}
	if err := service.checkSignatureTopics(ctx, state); err != nil {
		return err
	}
	if err := service.checkRetention(ctx, state); err != nil {
		return err
	}
	if err := service.checkRequestsTopic(ctx); err != nil {
		return err
	}
	if err := service.checkFeedLimits(ctx, state); err != nil {
		return err
	}
	if err := service.checkTraceTopics(ctx, state); err != nil {
		return err
	}
	return service.verifyACLs(ctx, append(ACLs(state), OperatorACLs...))
}

// checkTraceTopics refuses a missing trace topic, one with more than one partition and one whose configs differ from
// traceConfigs, on an install whose operator init predates them or that skipped the re-run.
func (service *Service) checkTraceTopics(ctx context.Context, state State) error {
	topics := traceTopics(state)
	request := kmsg.NewPtrMetadataRequest()
	for _, topic := range topics {
		requested := kmsg.NewMetadataRequestTopic()
		requested.Topic = kmsg.StringPtr(topic)
		request.Topics = append(request.Topics, requested)
	}
	response, err := request.RequestWith(ctx, service.Operator)
	if err != nil {
		return err
	}
	for _, topic := range response.Topics {
		if topic.ErrorCode == kerr.UnknownTopicOrPartition.Code {
			return fmt.Errorf("trace topic %s is missing; operator init creates it", *topic.Topic)
		}
	}
	if err := service.onePartition(ctx, false, topics...); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(traceConfigs)) {
		values, err := service.topicConfigs(ctx, name, topics...)
		if err != nil {
			return err
		}
		for _, topic := range topics {
			if values[topic] != traceConfigs[name] {
				return fmt.Errorf("topic %s %s is %s, want %s; operator init sets it", topic, name, values[topic], traceConfigs[name])
			}
		}
	}
	return nil
}

// EnsureTraceTopics creates wherry.traces and the trace topic of every live tenant where missing, sets traceConfigs
// on each, new or existing, and converges, for operator init: a re-run gives an install that predates the topics every
// one of them and their grants.
func (service *Service) EnsureTraceTopics(ctx context.Context) error {
	state, err := service.LoadState(ctx)
	if err != nil {
		return err
	}
	if err := service.traceTopics(ctx, traceTopics(state)...); err != nil {
		return err
	}
	return service.converge(ctx)
}

// traceTopics creates topics with traceConfigs, then sets the configs on them, new or existing.
func (service *Service) traceTopics(ctx context.Context, topics ...string) error {
	if err := service.createTopicsWith(ctx, traceConfigs, topics...); err != nil {
		return err
	}
	return service.configureTopics(ctx, traceConfigs, topics...)
}

// traceTopics are wherry.traces and the trace topics of every live tenant. They stay out of tenantFeeds, whose callers
// apply the feeds' retention and record size.
func traceTopics(state State) []string {
	topics := []string{telemetry.TraceTopic("")}
	for _, tenant := range slices.Sorted(maps.Keys(state.Tenants)) {
		if !state.Tenants[tenant] {
			topics = append(topics, telemetry.TraceTopic(tenant))
		}
	}
	return topics
}

// traceRetentionMS is a trace topic's retention: spans are timing evidence, kept a week, where the feeds keep 30 days.
const traceRetentionMS = 7 * 24 * 60 * 60 * 1000

// traceConfigs are the trace topics' configs, one partition apart: deletion by time, the broker's timestamp, and the
// trace client's batch maximum as the record size.
var traceConfigs = map[string]string{
	"cleanup.policy":         "delete",
	"message.timestamp.type": "LogAppendTime",
	"retention.ms":           strconv.Itoa(traceRetentionMS),
	"max.message.bytes":      strconv.Itoa(telemetry.TraceBatchMaxBytes),
}

// checkSignatureTopics refuses a profile of a receiver whose membership has not ended when its signature topic is
// missing.
func (service *Service) checkSignatureTopics(ctx context.Context, state State) error {
	for _, pool := range slices.Sorted(maps.Keys(state.Pools)) {
		tasks, err := service.taskTopics(ctx, pool)
		if err != nil {
			return err
		}
		for _, receiver := range slices.Sorted(maps.Keys(state.Receivers)) {
			config := state.Receivers[receiver]
			if config.Pool != pool || state.Ended[ReceiverPrincipal(receiver)] {
				continue
			}
			for _, profile := range config.Profiles {
				if topic := SignatureTopic(pool, profile.Agent, profile.Labels); !slices.Contains(tasks, topic) {
					return fmt.Errorf("receiver %s profile %s: signature topic %s is missing; apply pool %s's file with the same terms to create it", receiver, profile.Name, topic, pool)
				}
			}
		}
	}
	return nil
}

func (service *Service) LoadState(ctx context.Context) (State, error) {
	return Load(ctx, service.Operator)
}

// FeedRecordLimit is the largest record batch a tenant's feed and transcript topic take, their max.message.bytes, and
// the most a receiver's producer batches: a result lists a reference artifact for each output it returns.
const FeedRecordLimit = 2 << 20

// feedConfigs are the configs set on tenant feeds beyond the retention they are created with, by add --tenant and
// apply --pool.
var feedConfigs = map[string]string{"max.message.bytes": strconv.Itoa(FeedRecordLimit)}

// tenantTopics creates tenant's feed and transcript topic, then sets feedConfigs on them, new or existing.
func (service *Service) tenantTopics(ctx context.Context, tenant string) error {
	topics := []string{TenantTopic(tenant), TenantTranscriptTopic(tenant)}
	if err := service.createTopics(ctx, strconv.Itoa(tenantRetentionMS), topics...); err != nil {
		return err
	}
	return service.configureTopics(ctx, feedConfigs, topics...)
}

// tenantFeeds are the feeds and transcript topics of every live tenant.
func tenantFeeds(state State) []string {
	var topics []string
	for _, tenant := range slices.Sorted(maps.Keys(state.Tenants)) {
		if !state.Tenants[tenant] {
			topics = append(topics, TenantTopic(tenant), TenantTranscriptTopic(tenant))
		}
	}
	return topics
}

// tenantRetentionMS is the tenant feed's and transcript topic's default: the transcript topic carries transcripts, which
// hold anything the agent printed.
const tenantRetentionMS = 30 * 24 * 60 * 60 * 1000

// receiversConfigs are a pool's receivers topic configs: readers want only each receiver's latest advertisement, which
// is its key's latest record. Compaction cleans closed segments alone, so a segment closes within the compaction lag.
var receiversConfigs = map[string]string{
	"cleanup.policy":         "compact,delete",
	"message.timestamp.type": "LogAppendTime",
	"retention.ms":           "604800000",
	"segment.ms":             "3600000",
	"max.compaction.lag.ms":  "3600000",
}

// poolConfigs are a pool's tasks and events topic configs beyond retention.ms and the timestamp type: retention by time
// alone, deleting a record within an hour of its bound as segments roll hourly.
var poolConfigs = map[string]string{"cleanup.policy": "delete", "retention.bytes": "-1", "segment.ms": "3600000"}

// custodianConfigs are a pool's snapshot topic configs: readers want the latest committed snapshot, which compaction
// keeps under its one key forever.
var custodianConfigs = map[string]string{
	"cleanup.policy":         "compact",
	"message.timestamp.type": "LogAppendTime",
	"retention.ms":           "-1",
}

// progressConfigs are a receiver's progress topic configs: an adopter wants each run's latest offset, its key's latest
// record, while the pool's tasks topic, at retentionMS, keeps the run.
func progressConfigs(retentionMS int64) map[string]string {
	configs := maps.Clone(receiversConfigs)
	configs["retention.ms"] = strconv.FormatInt(retentionMS, 10)
	return configs
}

// taskRetention is the greatest retention.ms among pool's task topics, -1 unlimited, and the retention pool's recorded
// terms require when it has none.
func (service *Service) taskRetention(ctx context.Context, state State, pool string) (int64, error) {
	tasks, err := service.taskTopics(ctx, pool)
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		bounds, err := poolRetention(withDefaults(state.Pools[pool]))
		return bounds.tasks, err
	}
	retentions, err := service.topicRetentions(ctx, tasks...)
	if err != nil {
		return 0, err
	}
	greatest := retentions[tasks[0]]
	for _, topic := range tasks[1:] {
		if retentionAtLeast(retentions[topic], greatest) {
			greatest = retentions[topic]
		}
	}
	return greatest, nil
}

// progressTopics creates the progress topics of pool's live receivers and converges existing ones on their configs.
func (service *Service) progressTopics(ctx context.Context, state State, pool string) error {
	var topics []string
	for receiver, config := range state.Receivers {
		if config.Pool == pool && !state.Ended[ReceiverPrincipal(receiver)] {
			topics = append(topics, ReceiverProgressTopic(receiver))
		}
	}
	if len(topics) == 0 {
		return nil
	}
	minimum, err := service.taskRetention(ctx, state, pool)
	if err != nil {
		return err
	}
	if err := service.createTopicsWith(ctx, progressConfigs(minimum), topics...); err != nil {
		return err
	}
	current, err := service.topicRetentions(ctx, topics...)
	if err != nil {
		return err
	}
	// A progress topic's retention, like the tasks topic's, is never lowered.
	for _, topic := range topics {
		value := minimum
		if retentionAtLeast(current[topic], minimum) {
			value = current[topic]
		}
		if err := service.configureTopics(ctx, progressConfigs(value), topic); err != nil {
			return err
		}
	}
	return nil
}

const retentionMarginMS = 24 * 60 * 60 * 1000

type retentionBounds struct {
	tasks int64
	feed  int64
}

// poolRetention derives the pool topics' and its tenant feeds' minimum retention.ms from terms with defaults applied.
func poolRetention(terms Terms) (retentionBounds, error) {
	if terms.StartByLimitMS > tenantRetentionMS-MaxRunDurationMS {
		return retentionBounds{}, fmt.Errorf("start_by_limit requires tenant feed retention.ms of at least %d", terms.StartByLimitMS+MaxRunDurationMS)
	}
	feed := int64(terms.StartByLimitMS) + MaxRunDurationMS
	return retentionBounds{tasks: feed + retentionMarginMS, feed: feed}, nil
}

func (service *Service) appendChecked(ctx context.Context, key []byte, record Record) (State, error) {
	state, _, err := service.appendRecord(ctx, key, record)
	return state, err
}

// appendRecord is appendChecked that also returns the record's wherry.operator offset.
func (service *Service) appendRecord(ctx context.Context, key []byte, record Record) (State, int64, error) {
	state, encoded, err := service.planRecord(ctx, record)
	if err != nil {
		return State{}, 0, err
	}
	produced, err := service.Operator.ProduceSync(ctx, &kgo.Record{Topic: OperatorTopic, Key: key, Value: encoded}).First()
	if err != nil {
		return State{}, 0, fmt.Errorf("write operator record: %w", err)
	}
	appended(record)
	return state, produced.Offset, nil
}

// Tests replace appended to act, as a concurrent operator command would, once a record is on wherry.operator.
var appended = func(Record) {}

// planRecord is the state once record is appended and record encoded, refusing a record the state refuses.
func (service *Service) planRecord(ctx context.Context, record Record) (State, []byte, error) {
	if err := service.createTopics(ctx, "-1", OperatorTopic); err != nil {
		return State{}, nil, err
	}
	state, err := service.LoadState(ctx)
	if err != nil {
		return State{}, nil, err
	}
	encoded, err := EncodeRecord(record)
	if err != nil {
		return State{}, nil, err
	}
	decoded, _ := DecodeRecord(encoded)
	if err := apply(&state, decoded); err != nil {
		return State{}, nil, err
	}
	if err := state.CheckNames(); err != nil {
		return State{}, nil, err
	}
	return state, encoded, nil
}

func (service *Service) createTopics(ctx context.Context, retentionMS string, topics ...string) error {
	return service.createTopicsWith(ctx, map[string]string{"cleanup.policy": "delete", "message.timestamp.type": "LogAppendTime", "retention.ms": retentionMS}, topics...)
}

func (service *Service) createTopicsWith(ctx context.Context, values map[string]string, topics ...string) error {
	configs := map[string]*string{}
	for name, value := range values {
		configs[name] = kadm.StringPtr(value)
	}
	responses, err := kadm.NewClient(service.Operator).CreateTopics(ctx, 1, -1, configs, topics...)
	if err != nil {
		return err
	}
	for _, response := range responses {
		if response.Err != nil && !errors.Is(response.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", response.Topic, response.Err)
		}
	}
	deadline := time.Now().Add(topicWait)
	for service.propagating(ctx, topics) && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(listBackoff):
		}
	}
	return nil
}

// propagating reports whether a broker's own metadata lacks one of topics or a leader for one of their partitions, as
// it does until a created topic's metadata reaches it; describes and config changes it answers fail until then.
func (service *Service) propagating(ctx context.Context, topics []string) bool {
	metadata, err := kadm.NewClient(service.Operator).BrokerMetadata(ctx)
	if err != nil {
		return false
	}
	request := kmsg.NewPtrMetadataRequest()
	for _, topic := range topics {
		requested := kmsg.NewMetadataRequestTopic()
		requested.Topic = kmsg.StringPtr(topic)
		request.Topics = append(request.Topics, requested)
	}
	for _, broker := range metadata.Brokers {
		response, err := request.RequestWith(ctx, service.Operator.Broker(int(broker.NodeID)))
		if err != nil {
			return false
		}
		for _, topic := range response.Topics {
			if kerr.IsRetriable(kerr.ErrorForCode(topic.ErrorCode)) || len(topic.Partitions) == 0 {
				return true
			}
			for _, partition := range topic.Partitions {
				if kerr.IsRetriable(kerr.ErrorForCode(partition.ErrorCode)) || partition.Leader < 0 {
					return true
				}
			}
		}
	}
	return false
}

// configureTopicRetention sets each of topics' retention.ms to minimum unless it is already at least that: a run
// submitted under longer terms needs the retention they derived. Each topic also ends at least at the one before it, as
// a pool's events topic must keep a run's events as long as its tasks topic keeps the run.
func (service *Service) configureTopicRetention(ctx context.Context, minimum int64, topics ...string) error {
	retentions, err := service.topicRetentions(ctx, topics...)
	if err != nil {
		return err
	}
	for _, topic := range topics {
		value := minimum
		if retentionAtLeast(retentions[topic], minimum) {
			value = retentions[topic]
		}
		minimum = value
		// Admission measures a run's age from the broker's timestamp of its submission.
		if err := service.configureTopics(ctx, map[string]string{"retention.ms": strconv.FormatInt(value, 10), "message.timestamp.type": "LogAppendTime"}, topic); err != nil {
			return err
		}
	}
	return nil
}

func (service *Service) configureTopics(ctx context.Context, values map[string]string, topics ...string) error {
	if len(topics) == 0 {
		return nil
	}
	var configs []kadm.AlterConfig
	for name, value := range values {
		configs = append(configs, kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: &value})
	}
	responses, err := kadm.NewClient(service.Operator).AlterTopicConfigs(ctx, configs, topics...)
	if err != nil {
		return err
	}
	for _, response := range responses {
		if response.Err != nil {
			return fmt.Errorf("configure topic %s: %w", response.Name, response.Err)
		}
	}
	// The controller accepts the change before each broker applies it from the metadata log, and a describe that broker
	// answers meanwhile returns the old value.
	deadline := time.Now().Add(topicWait)
	for {
		applied, err := service.configured(ctx, values, topics)
		if applied {
			return nil
		}
		if !time.Now().Before(deadline) {
			if err != nil {
				return fmt.Errorf("configure topics %s: %w", strings.Join(topics, ", "), err)
			}
			return fmt.Errorf("configure topics %s: not applied within %s", strings.Join(topics, ", "), topicWait)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(listBackoff):
		}
	}
}

// configured reports whether a describe of topics shows each of values. A failed describe confirms nothing.
func (service *Service) configured(ctx context.Context, values map[string]string, topics []string) (bool, error) {
	for name, value := range values {
		got, err := service.topicConfigs(ctx, name, topics...)
		if err != nil {
			return false, err
		}
		for _, topic := range topics {
			if got[topic] != value {
				return false, nil
			}
		}
	}
	return true, nil
}

func (service *Service) topicRetentions(ctx context.Context, topics ...string) (map[string]int64, error) {
	values, err := service.topicConfigs(ctx, "retention.ms", topics...)
	if err != nil {
		return nil, err
	}
	retentions := map[string]int64{}
	for topic, value := range values {
		if retentions[topic], err = strconv.ParseInt(value, 10, 64); err != nil {
			return nil, fmt.Errorf("topic %s retention.ms: %w", topic, err)
		}
	}
	return retentions, nil
}

func (service *Service) topicConfigs(ctx context.Context, name string, topics ...string) (map[string]string, error) {
	resources, err := kadm.NewClient(service.Operator).DescribeTopicConfigs(ctx, topics...)
	if err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, resource := range resources {
		if resource.Err != nil {
			return nil, fmt.Errorf("describe topic %s: %w", resource.Name, resource.Err)
		}
		for _, config := range resource.Configs {
			if config.Key == name && config.Value != nil {
				values[resource.Name] = *config.Value
			}
		}
	}
	for _, topic := range topics {
		if _, ok := values[topic]; !ok {
			return nil, fmt.Errorf("topic %s has no %s", topic, name)
		}
	}
	return values, nil
}

func (service *Service) checkPoolFeedsRetention(ctx context.Context, state State, pool string, minimum int64) error {
	var topics []string
	for tenant, pools := range state.Entitlements {
		if pools[pool] {
			topics = append(topics, TenantTopic(tenant), TenantTranscriptTopic(tenant))
		}
	}
	if len(topics) == 0 {
		return nil
	}
	retentions, err := service.topicRetentions(ctx, topics...)
	if err != nil {
		return err
	}
	for _, topic := range topics {
		if !retentionAtLeast(retentions[topic], minimum) {
			return fmt.Errorf("topic %s retention.ms %d is below required %d", topic, retentions[topic], minimum)
		}
	}
	return nil
}

func (service *Service) checkRetention(ctx context.Context, state State) (err error) {
	topics := []string{OperatorTopic}
	for receiver := range state.Receivers {
		topics = append(topics, ReceiverTopic(receiver))
	}
	for principal, host := range state.Hosts {
		if !state.Ended[principal] {
			topics = append(topics, HostTopic(host.Tenant, host.Name))
		}
	}
	keyTopics := len(topics)
	tasks := map[string][]string{}
	for pool := range state.Pools {
		if tasks[pool], err = service.taskTopics(ctx, pool); err != nil {
			return err
		}
		topics = append(append(topics, tasks[pool]...), PoolEventsTopic(pool))
	}
	topics = append(topics, tenantFeeds(state)...)
	for receiver := range state.Receivers {
		if !state.Ended[ReceiverPrincipal(receiver)] {
			topics = append(topics, ReceiverProgressTopic(receiver))
		}
	}
	retentions, err := service.topicRetentions(ctx, topics...)
	if err != nil {
		return err
	}
	for _, topic := range topics[:keyTopics] {
		if retentions[topic] != -1 {
			return fmt.Errorf("topic %s retention.ms is %d, want -1", topic, retentions[topic])
		}
	}
	var poolTopics []string
	for pool := range state.Pools {
		poolTopics = append(append(poolTopics, tasks[pool]...), PoolEventsTopic(pool))
	}
	types, err := service.topicConfigs(ctx, "message.timestamp.type", poolTopics...)
	if err != nil {
		return err
	}
	for _, topic := range poolTopics {
		if types[topic] != "LogAppendTime" {
			return fmt.Errorf("topic %s message.timestamp.type is %s, want LogAppendTime", topic, types[topic])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(poolConfigs)) {
		values, err := service.topicConfigs(ctx, name, poolTopics...)
		if err != nil {
			return err
		}
		for _, topic := range poolTopics {
			if values[topic] != poolConfigs[name] {
				return fmt.Errorf("topic %s %s is %s, want %s", topic, name, values[topic], poolConfigs[name])
			}
		}
	}
	var custodianTopics, receiversTopics []string
	for pool := range state.Pools {
		custodianTopics = append(custodianTopics, CustodianTopic(pool))
		receiversTopics = append(receiversTopics, PoolReceiversTopic(pool))
	}
	for _, checked := range []struct {
		topics  []string
		configs map[string]string
	}{{custodianTopics, custodianConfigs}, {receiversTopics, receiversConfigs}} {
		for _, name := range slices.Sorted(maps.Keys(checked.configs)) {
			values, err := service.topicConfigs(ctx, name, checked.topics...)
			if err != nil {
				return err
			}
			for _, topic := range checked.topics {
				if values[topic] != checked.configs[name] {
					return fmt.Errorf("topic %s %s is %s, want %s", topic, name, values[topic], checked.configs[name])
				}
			}
		}
	}
	if err := service.onePartition(ctx, false, slices.Concat(poolTopics, custodianTopics, receiversTopics)...); err != nil {
		return err
	}
	for pool, terms := range state.Pools {
		bounds, err := poolRetention(terms)
		if err != nil {
			return fmt.Errorf("pool %s: %w", pool, err)
		}
		// The events and progress topics keep at least the greatest task topic's retention, -1 unlimited.
		greatest := bounds.tasks
		for _, topic := range tasks[pool] {
			if !retentionAtLeast(retentions[topic], bounds.tasks) {
				return fmt.Errorf("topic %s retention.ms %d is below required %d", topic, retentions[topic], bounds.tasks)
			}
			if retentionAtLeast(retentions[topic], greatest) {
				greatest = retentions[topic]
			}
		}
		eventsTopic := PoolEventsTopic(pool)
		if !retentionAtLeast(retentions[eventsTopic], greatest) {
			return fmt.Errorf("topic %s retention.ms %d is below tasks retention.ms %d", eventsTopic, retentions[eventsTopic], greatest)
		}
		for receiver, config := range state.Receivers {
			progress := ReceiverProgressTopic(receiver)
			if config.Pool == pool && !state.Ended[ReceiverPrincipal(receiver)] && !retentionAtLeast(retentions[progress], greatest) {
				return fmt.Errorf("topic %s retention.ms %d is below tasks retention.ms %d", progress, retentions[progress], greatest)
			}
		}
		for tenant, pools := range state.Entitlements {
			for _, feed := range []string{TenantTopic(tenant), TenantTranscriptTopic(tenant)} {
				if pools[pool] && !retentionAtLeast(retentions[feed], bounds.feed) {
					return fmt.Errorf("topic %s retention.ms %d is below required %d", feed, retentions[feed], bounds.feed)
				}
			}
		}
	}
	return nil
}

// onePartition refuses any of topics without exactly one partition, passing one that does not exist if absent allows
// it. One partition is what gives the custodian group a single assignee and readers one order; partitions cannot be
// removed, so a pool topic with more is recreated.
func (service *Service) onePartition(ctx context.Context, absent bool, topics ...string) error {
	// kadm's ListTopics answers from metadata up to 5s old, which can predate a topic's creation.
	request := kmsg.NewPtrMetadataRequest()
	for _, topic := range topics {
		requested := kmsg.NewMetadataRequestTopic()
		requested.Topic = kmsg.StringPtr(topic)
		request.Topics = append(request.Topics, requested)
	}
	response, err := request.RequestWith(ctx, service.Operator)
	if err != nil {
		return err
	}
	for _, topic := range response.Topics {
		if absent && topic.ErrorCode == kerr.UnknownTopicOrPartition.Code {
			continue
		}
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			return fmt.Errorf("topic %s: %w", *topic.Topic, err)
		}
		if partitions := len(topic.Partitions); partitions != 1 {
			return fmt.Errorf("topic %s has %d partitions, want 1", *topic.Topic, partitions)
		}
	}
	return nil
}

func retentionAtLeast(actual, minimum int64) bool {
	return actual == -1 || minimum != -1 && actual >= minimum
}

func (service *Service) configureGroup(ctx context.Context, pool string, terms Terms) error {
	values := map[string]string{"share.renew.acknowledge.enable": "true", "share.auto.offset.reset": "earliest", "share.delivery.count.limit": strconv.Itoa(int(terms.DeliveryLimit)), "share.record.lock.duration.ms": strconv.FormatInt(int64(terms.LockDurationMS), 10), "share.isolation.level": "read_committed"}
	resource := kmsg.NewIncrementalAlterConfigsRequestResource()
	resource.ResourceType = kmsg.ConfigResourceTypeGroupConfig
	resource.ResourceName = PoolGroup(pool)
	for name, value := range values {
		config := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
		config.Name = name
		config.Value = &value
		config.Op = kmsg.IncrementalAlterConfigOpSet
		resource.Configs = append(resource.Configs, config)
	}
	request := kmsg.NewPtrIncrementalAlterConfigsRequest()
	request.Resources = []kmsg.IncrementalAlterConfigsRequestResource{resource}
	response, err := service.Operator.Request(ctx, request)
	if err != nil {
		return err
	}
	result := response.(*kmsg.IncrementalAlterConfigsResponse).Resources[0]
	if result.ErrorCode != 0 {
		return fmt.Errorf("configure share group: %w", kerr.ErrorForCode(result.ErrorCode))
	}
	return nil
}

func (service *Service) upsertUser(ctx context.Context, user string) (string, error) {
	password, err := Password()
	if err != nil {
		return "", err
	}
	return password, setSCRAM(ctx, service.Operator, user, password)
}

// Password is a new random SCRAM password.
func Password() (string, error) {
	random := make([]byte, 32)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(random), nil
}

// CredentialID is a new identifier for a host credential or request: 16 random bytes in lowercase hex, which never
// begins with "-", so a command line takes it as an operand.
func CredentialID() (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return hex.EncodeToString(random), nil
}

// setSCRAM creates user's SCRAM credential, or replaces it, with password.
func setSCRAM(ctx context.Context, client *kgo.Client, user, password string) error {
	results, err := kadm.NewClient(client).AlterUserSCRAMs(ctx, nil, []kadm.UpsertSCRAM{{User: user, Mechanism: kadm.ScramSha512, Iterations: 4096, Password: password}})
	if err != nil {
		return err
	}
	if err := results.Error(); err != nil {
		return fmt.Errorf("create SCRAM credential: %w", err)
	}
	return nil
}

func (service *Service) applyQuota(ctx context.Context, state State, tenant, principal string) error {
	var rate int64
	var request float64
	for pool := range state.Entitlements[tenant] {
		terms := state.Pools[pool]
		if rate == 0 || terms.ProducerByteRate < rate {
			rate = terms.ProducerByteRate
		}
		if request == 0 || terms.RequestPercentage < request {
			request = terms.RequestPercentage
		}
	}
	results, err := kadm.NewClient(service.Operator).AlterClientQuotas(ctx, []kadm.AlterClientQuotaEntry{{Entity: kadm.ClientQuotaEntity{{Type: "user", Name: &principal}}, Ops: []kadm.AlterClientQuotaOp{{Key: "producer_byte_rate", Value: float64(rate), Remove: rate == 0}, {Key: "request_percentage", Value: request, Remove: rate == 0}}}})
	if err != nil {
		return err
	}
	for _, result := range results {
		if result.Err != nil {
			return fmt.Errorf("alter client quota: %w", result.Err)
		}
	}
	return nil
}

// checkFeedLimits reports a tenant feed or transcript topic whose max.message.bytes is below FeedRecordLimit.
func (service *Service) checkFeedLimits(ctx context.Context, state State) error {
	feeds := tenantFeeds(state)
	if len(feeds) == 0 {
		return nil
	}
	values, err := service.topicConfigs(ctx, "max.message.bytes", feeds...)
	if err != nil {
		return err
	}
	for _, feed := range feeds {
		limit, err := strconv.ParseInt(values[feed], 10, 64)
		if err != nil {
			return fmt.Errorf("topic %s max.message.bytes: %w", feed, err)
		}
		if limit < FeedRecordLimit {
			return fmt.Errorf("topic %s max.message.bytes %d is below required %d", feed, limit, FeedRecordLimit)
		}
	}
	return nil
}

// brokerSetting reads a numeric setting from every broker, combining values with pick.
func (service *Service) brokerSetting(ctx context.Context, name string, pick func(a, b int64) int64) (int64, error) {
	client := kadm.NewClient(service.Operator)
	brokers, err := client.ListBrokers(ctx)
	if err != nil {
		return 0, err
	}
	resources, err := client.DescribeBrokerConfigs(ctx, brokers.NodeIDs()...)
	if err != nil {
		return 0, err
	}
	var value int64
	found := 0
	for _, resource := range resources {
		if resource.Err != nil {
			return 0, resource.Err
		}
		for _, config := range resource.Configs {
			if config.Key != name || config.Value == nil {
				continue
			}
			parsed, err := strconv.ParseInt(*config.Value, 10, 64)
			if err != nil {
				return 0, err
			}
			if found == 0 {
				value = parsed
			} else {
				value = pick(value, parsed)
			}
			found++
		}
	}
	if found != len(brokers) {
		return 0, fmt.Errorf("broker setting %s is not readable on every broker", name)
	}
	return value, nil
}

// checkLimits refuses a pool whose largest receiver records the broker or a producer would refuse, and returns the
// record limit of its tasks topic. With raised, a feed below FeedRecordLimit counts as raised to it.
func (service *Service) checkLimits(ctx context.Context, state State, pool string, raised bool) (int64, error) {
	tasks, feeds, err := service.recordLimits(ctx, state, pool, raised)
	if err != nil {
		return 0, err
	}
	for _, record := range feedRecords {
		if record.batch > feeds {
			return 0, fmt.Errorf("%s record is %d bytes, over the %d-byte record limit", record.name, record.batch, feeds)
		}
	}
	if taskRecord.batch > tasks {
		return 0, fmt.Errorf("%s record is %d bytes, over the tasks topic's %d-byte record limit", taskRecord.name, taskRecord.batch, tasks)
	}
	return tasks, nil
}

// recordLimits are the largest record batches that every task topic of the pool, for submissions, and the feeds of its
// tenants, for receiver records, accept, each within what its producers batch. A topic's max.message.bytes overrides
// the brokers' message.max.bytes, which bounds a pool with no task topic yet.
func (service *Service) recordLimits(ctx context.Context, state State, pool string, raised bool) (int64, int64, error) {
	limit, err := service.brokerSetting(ctx, "message.max.bytes", func(a, b int64) int64 { return min(a, b) })
	if err != nil {
		return 0, 0, err
	}
	tasksTopics, err := service.taskTopics(ctx, pool)
	if err != nil {
		return 0, 0, err
	}
	topics := slices.Clone(tasksTopics)
	for tenant, pools := range state.Entitlements {
		if pools[pool] {
			topics = append(topics, TenantTopic(tenant), TenantTranscriptTopic(tenant))
		}
	}
	resources, err := kadm.NewClient(service.Operator).DescribeTopicConfigs(ctx, topics...)
	if err != nil {
		return 0, 0, err
	}
	// Hosts, like the operator's client, produce with franz-go's default batch maximum, and receivers with FeedRecordLimit.
	tasks, feeds := int64(service.Operator.OptValue(kgo.ProducerBatchMaxBytes).(int32)), int64(FeedRecordLimit)
	if len(tasksTopics) == 0 {
		tasks = min(tasks, limit)
	}
	for _, resource := range resources {
		// A topic without its own max.message.bytes takes each broker's message.max.bytes; one set on the topic overrides
		// them.
		topic := limit
		if resource.Err != nil {
			return 0, 0, fmt.Errorf("describe topic %s: %w", resource.Name, resource.Err)
		}
		for _, config := range resource.Configs {
			if config.Key != "max.message.bytes" || config.Value == nil {
				continue
			}
			parsed, err := strconv.ParseInt(*config.Value, 10, 64)
			if err != nil {
				return 0, 0, err
			}
			if config.Source == kmsg.ConfigSourceDynamicTopicConfig {
				topic = parsed
			} else {
				topic = min(topic, parsed)
			}
		}
		switch {
		case slices.Contains(tasksTopics, resource.Name):
			tasks = min(tasks, topic)
		case raised:
			feeds = min(feeds, max(topic, FeedRecordLimit))
		default:
			feeds = min(feeds, topic)
		}
	}
	return tasks, feeds, nil
}

// taskRecord is the smallest task a host submits, carrying a maximum envelope and a submit wrap, with the size of a
// record batch holding it alone, signed. TestTaskRecordIsPinned builds and signs it to pin this.
var taskRecord = struct {
	name  string
	batch int64
}{"a task with a maximum envelope", 89326}

// feedRecords are the largest bounded records a receiver writes to a feed, as a refusal names them, each with the size
// of a record batch holding it alone, signed. TestFeedRecordsArePinned builds and signs each record to pin these.
var feedRecords = []struct {
	name  string
	batch int64
}{
	{"an output chunk", 468880},
	{"a result", 1259793},
	{"a result returning S3 outputs", 822868},
	{"a transcript chunk", 933498},
}

// createBundle opens the file that writeBundle fills and closeBundle completes. Without replace it creates path itself,
// refusing an existing file. With replace it opens a temporary file beside path that closeBundle renames to path, so
// a reader of path never sees part of a bundle.
func createBundle(path string, replace bool) (*bundleFile, error) {
	var file *os.File
	var err error
	if replace {
		file, err = os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	} else {
		file, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	}
	if err != nil {
		return nil, err
	}
	return &bundleFile{file, path, replace}, nil
}

type bundleFile struct {
	*os.File
	path    string
	replace bool
}

// Tests replace these to fail a bundle's write, sync, close, rename or removal.
var (
	writeFile  = (*os.File).Write
	syncFile   = (*os.File).Sync
	closeFile  = (*os.File).Close
	renameFile = os.Rename
	removeFile = os.Remove
)

// closeBundle syncs and closes a bundle, or a storage keys file, and, with replace, renames it to its path. On failure
// it removes the file it created, so a retry can create it, and says so when it cannot: the file holds a secret.
func closeBundle(bundle *bundleFile, err *error) {
	if *err == nil {
		*err = syncFile(bundle.File)
	}
	if closeErr := closeFile(bundle.File); *err == nil {
		*err = closeErr
	}
	if *err == nil && bundle.replace {
		*err = renameFile(bundle.Name(), bundle.path)
	}
	if *err == nil {
		return
	}
	if removeErr := removeFile(bundle.Name()); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		*err = fmt.Errorf("%w; %s could not be removed and may hold the new secret: %w", *err, bundle.Name(), removeErr)
	}
}

// ReplaceBundle writes contents to the bundle at path, replacing any file there.
func ReplaceBundle(path string, contents Bundle) (err error) {
	bundle, err := createBundle(path, true)
	if err != nil {
		return err
	}
	defer closeBundle(bundle, &err)
	return writeBundle(bundle, contents)
}

func writeBundle(bundle *bundleFile, contents Bundle) error {
	encoded, err := yaml.Marshal(contents)
	if err != nil {
		return err
	}
	_, err = writeFile(bundle.File, encoded)
	return err
}
