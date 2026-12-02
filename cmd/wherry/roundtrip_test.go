package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	json "encoding/json/v2"
	"encoding/pem"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/credential"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/receiver"
	"github.com/benemon/wherry/internal/signed"
	"github.com/benemon/wherry/internal/wire"
	"github.com/benemon/wherry/pluginsdk"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"gopkg.in/yaml.v3"
)

// platformText is the receiver's platform credential for the test plugin's profile, and deployText the host's task
// credential.
const (
	platformText = "s3cr3t-platform-credential"
	deployText   = "s3cr3t-deploy-key-credential"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// tlsCluster is tlsBroker with admin and wherry.operator its super users.
func tlsCluster(t *testing.T, opts ...kfake.Opt) (*kfake.Cluster, string) {
	t.Helper()
	cluster, ca := tlsBroker(t, append([]kfake.Opt{kfake.Superuser("SCRAM-SHA-512", "admin", "password"), kfake.Superuser("SCRAM-SHA-512", "wherry.operator", "operator-password")}, opts...)...)
	// wherry.requests, as operator init leaves it.
	if err := (&operator.Service{Operator: connectTLS(t, cluster.ListenAddrs()[0], ca, "admin", "password")}).EnsureRequestsTopic(context.Background()); err != nil {
		t.Fatal(err)
	}
	return cluster, ca
}

// testCA is the CA every tlsBroker's certificate chains to, one per test process, which no system root trusts: each test
// configuration names it in ca_cert. Its certificate, key, PEM and the PEM's file.
var testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  string
	file string
}

// newTestCA makes testCA and writes its PEM to file.
func newTestCA(file string) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "wherry-test-ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(file, certPEM, 0o600); err != nil {
		return err
	}
	testCA.cert, testCA.key, testCA.pem, testCA.file = cert, key, string(certPEM), file
	return nil
}

// testRoots is the pool a ca_cert holding testCA's PEM and extra, as a test configuration's does, builds.
func testRoots(t *testing.T, extra ...string) *x509.CertPool {
	t.Helper()
	roots, err := operator.RootPool(caCert(extra...))
	if err != nil {
		t.Fatal(err)
	}
	return roots
}

// caCert is a configuration's ca_cert value for a test: testCA's PEM with extra, other CAs' PEMs, after it.
func caCert(extra ...string) string {
	return strings.Join(append([]string{testCA.pem}, extra...), "")
}

// caCertYAML is the ca_cert line of a configuration written by hand: caCert as a block scalar.
func caCertYAML(extra ...string) string {
	return "ca_cert: |\n  " + strings.ReplaceAll(strings.TrimSpace(caCert(extra...)), "\n", "\n  ") + "\n"
}

// tlsBroker is kfake behind TLS with a certificate testCA signed, whose PEM it returns, enforcing ACLs on principals
// that log in over TLS.
func tlsBroker(t *testing.T, opts ...kfake.Opt) (*kfake.Cluster, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "roundtrip"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, template, testCA.cert, &key.PublicKey, testCA.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	pair, err := tls.X509KeyPair(certPEM, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	cluster := kfake.MustCluster(append([]kfake.Opt{kfake.TLS(&tls.Config{Certificates: []tls.Certificate{pair}}), kfake.EnableSASL(), kfake.EnableACLs()}, opts...)...)
	t.Cleanup(cluster.Close)
	return cluster, testCA.pem
}

func connectTLS(t *testing.T, address, ca, user, password string) *kgo.Client {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(ca))
	client, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.DialTLSConfig(&tls.Config{RootCAs: roots}), kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

// A password file's last line break is not part of the password, for every client KafkaOpts builds; the operator
// command's client and a revocation probe stand for them.
func TestPasswordLineBreakIsNotThePassword(t *testing.T) {
	ctx := context.Background()
	cluster, ca := tlsCluster(t)
	address := cluster.ListenAddrs()[0]
	dir := t.TempDir()
	passwordPath := filepath.Join(dir, "password")
	if err := os.WriteFile(passwordPath, []byte("password\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	password, err := os.ReadFile(passwordPath)
	if err != nil {
		t.Fatal(err)
	}
	client, err := operatorKafka(address, "admin", string(password), testRoots(t))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("super-user client with a password file ending in a line break: %v", err)
	}
	service := &operator.Service{Operator: connectTLS(t, address, ca, "admin", "password"), Broker: address, Roots: testRoots(t)}
	// The superuser is authorised, so a probe that logs in finds it still authorised.
	if err := service.Probe("wherry.operator")(ctx, "admin", "password\n"); !errors.Is(err, operator.ErrStillAuthorised) {
		t.Fatalf("probe with a password ending in a line break = %v; want a login", err)
	}
	if err := service.Probe("wherry.operator")(ctx, "admin", "other"); errors.Is(err, operator.ErrStillAuthorised) {
		t.Fatal("probe with a wrong password logged in")
	}
}

// apiVersions counts the connections clients built from a client's options open and the ApiVersions requests they write.
type apiVersions struct{ connections, requests atomic.Int64 }

func (c *apiVersions) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		c.connections.Add(1)
	}
}

func (c *apiVersions) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == int16(kmsg.ApiVersions) && err == nil {
		c.requests.Add(1)
	}
}

// A broker answers ApiVersions at v4 at most, so every client KafkaOpts builds asks at v4 and sends one ApiVersions
// request a connection; every other API keeps franz-go's default maximum.
func TestKafkaOptsAskApiVersionsOncePerConnection(t *testing.T) {
	ctx := context.Background()
	brokerVersions := kversion.Stable()
	brokerVersions.SetMaxKeyVersion(int16(kmsg.ApiVersions), 4)
	cluster, _ := tlsCluster(t, kfake.MaxVersions(brokerVersions))
	opts, err := operator.KafkaOpts(cluster.ListenAddrs()[0], "admin", "password", testRoots(t))
	if err != nil {
		t.Fatal(err)
	}
	var counted apiVersions
	client, err := kgo.NewClient(append(opts, kgo.WithHooks(&counted))...)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	brokers, err := kadm.NewClient(client).ListBrokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, broker := range brokers {
		if _, err := client.Broker(int(broker.NodeID)).Request(ctx, kmsg.NewPtrMetadataRequest()); err != nil {
			t.Fatal(err)
		}
	}
	connections, requests := counted.connections.Load(), counted.requests.Load()
	t.Logf("%d connections, %d ApiVersions requests", connections, requests)
	if connections <= int64(len(brokers)) || requests != connections {
		t.Fatalf("%d connections sent %d ApiVersions requests, want one each over a seed and %d brokers", connections, requests, len(brokers))
	}
	versions, _ := client.OptValue(kgo.MaxVersions).(*kversion.Versions)
	if versions == nil {
		t.Fatal("KafkaOpts sets no max versions")
	}
	differ := map[int16][2]int16{}
	defaults := kversion.Stable()
	defaults.EachMaxKeyVersion(func(key, version int16) {
		if own, _ := versions.LookupMaxKeyVersion(key); own != version {
			differ[key] = [2]int16{version, own}
		}
	})
	versions.EachMaxKeyVersion(func(key, version int16) {
		if _, ok := defaults.LookupMaxKeyVersion(key); !ok {
			differ[key] = [2]int16{-1, version}
		}
	})
	if want := map[int16][2]int16{int16(kmsg.ApiVersions): {5, 4}}; !reflect.DeepEqual(differ, want) {
		t.Fatalf("max versions differ from the default at %v, want only ApiVersions, 5 to 4", differ)
	}
}

// TestRoundTrip runs a task from a host's Submit through a receiver and the test plugin process to the host's Await,
// on records each side produces for the other: provisioning through wherry operator, bundles, the host and receiver
// constructors, plugin discovery and the plugin link, the platform credential's local source, the real claim, admission, the
// envelope the receiver opens through the pool's key custodian, dual write and feed reads.
func TestRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cluster, ca := tlsCluster(t)
	address := cluster.ListenAddrs()[0]
	service := &operator.Service{Operator: connectTLS(t, address, ca, "wherry.operator", "operator-password"),
		Broker: address, DeliveryCeiling: 10, LockCeilingMS: 60000}
	dir := t.TempDir()
	optional := false
	// The agent's model credential targets a catalog variable, which the host reads with no configuration entry; the
	// optional github-token targets GH_TOKEN, which no catalog entry reads.
	terms := operator.Terms{Agents: []operator.AgentTerms{{Name: "claude", Credentials: []operator.AgentCredential{
		{TaskCredential: wire.TaskCredential{Name: "anthropic-api-key", Env: "ANTHROPIC_API_KEY"}},
		{TaskCredential: wire.TaskCredential{Name: "github-token", Env: "GH_TOKEN"}, Required: &optional},
	}}}, DefaultAgent: "claude", DeliveryLimit: 5, LockDurationMS: 15000, ProducerByteRate: 1 << 20, RequestPercentage: 50}
	bucket := s3Oracle(t)
	if bucket == nil {
		bucket = fallbackS3(t)
	}
	terms.Storage = &operator.Storage{Endpoint: bucket.endpoint, Bucket: s3Bucket}
	// The operator recorded the tenant's storage keys, so the host bundles carry them and the host configuration maps
	// no pool to credentials of its own.
	service.Storage = func(string) (operator.StorageKeys, error) { return bucket.keys, nil }
	hostBundle, otherBundle, receiverBundle := filepath.Join(dir, "host.yaml"), filepath.Join(dir, "other.yaml"), filepath.Join(dir, "receiver.yaml")
	config := operator.ReceiverConfig{Receiver: "receiver-a", Pool: "pool-a",
		Profiles: []operator.ProfileSettings{{Name: "fake", Plugin: "fake", Agent: "claude", Labels: map[string]string{"gpu": "yes"},
			Config: map[string]any{"outputs": true, "finish": true, "inline_limit": 1000, "credential": "fake-token", "large_input": largeInput}}},
		PluginSHA256: map[string]string{"fake": fakeSHA256}}
	// host-c's bundle is written after the operator forgets the keys: a host without a storage credential.
	plainBundle := filepath.Join(dir, "plain.yaml")
	for _, step := range []func() error{
		func() error { _, err := service.PoolApplied(ctx, "pool-a", terms, false); return err },
		func() error { return service.TenantAdd(ctx, "tenant-a") },
		func() error { return service.TenantPoolAdd(ctx, "tenant-a", "pool-a") },
		func() error { return service.HostAdd(ctx, "tenant-a", "host-a", hostBundle) },
		func() error { return service.HostAdd(ctx, "tenant-a", "host-b", otherBundle) },
		func() error { return service.ReceiverAdd(ctx, config, service.Broker, receiverBundle) },
		func() error {
			service.Storage = nil
			return service.HostAdd(ctx, "tenant-a", "host-c", plainBundle)
		},
	} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}

	encoded, err := os.ReadFile(receiverBundle)
	if err != nil {
		t.Fatal(err)
	}
	var bundle operator.Bundle
	if err := yaml.Unmarshal(encoded, &bundle); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(dir, "receiver-state")
	logs := &syncBuffer{}
	logger := log.New(logs, "receiver: ", 0)
	newReceiver := func(plugins *plugins) *receiver.Receiver {
		t.Helper()
		r, err := receiver.New(bundle, testRoots(t, bucket.ca), stateDir, 0, plugins.profile, logger, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		plugins.logs, plugins.hold = r.PluginLogs(logs), r.HoldPlatformCredential
		return r
	}
	missing := &plugins{dir: t.TempDir(), running: map[string]*pluginsdk.Process{}}
	if err := newReceiver(missing).Run(ctx); err == nil || err.Error() != "profile fake: credential \"fake-token\" has no source in the receiver's configuration" {
		t.Fatalf("receiver without the credential's source: %v; want a configuration error", err)
	}
	t.Setenv("WHERRY_ROUNDTRIP_PLATFORM", platformText+"\n")
	sources := map[string]credential.Source{"fake-token": {Env: "WHERRY_ROUNDTRIP_PLATFORM"}}
	missing = &plugins{dir: t.TempDir(), credentials: sources, running: map[string]*pluginsdk.Process{}}
	if err := newReceiver(missing).Run(ctx); err == nil || err.Error() != "profile fake: no plugin for type fake" {
		t.Fatalf("receiver without its plugin: %v; want a configuration error", err)
	}
	read := recordPlugin(t)
	plugins := &plugins{dir: pluginDir, credentials: sources, logger: discard, running: map[string]*pluginsdk.Process{}}
	defer plugins.close()
	r := newReceiver(plugins)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- r.Run(runCtx) }()

	credentialPath, deployPath := filepath.Join(dir, "model"), filepath.Join(dir, "deploy-key")
	if err := os.WriteFile(credentialPath, []byte(credentialText), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(deployPath, []byte(deployText), 0o600); err != nil {
		t.Fatal(err)
	}
	// The agent's credential comes from its own variable in the submitting process, with no entry in the host's
	// configuration, and the task's from a command; the host has no source for the agent's optional credential, whose
	// variable is set but, being in no catalog entry, is not read.
	t.Setenv("ANTHROPIC_API_KEY", credentialText)
	t.Setenv("GH_TOKEN", "github-token-never-read")
	hostConfig := busclient.Config{Bundle: hostBundle, HostKey: filepath.Join(dir, "host.key"), StateDir: filepath.Join(dir, "host-state"), CACert: caCert(bucket.ca),
		Credentials: map[string]credential.Source{"deploy-key": {Command: []string{"cat", deployPath}}}}
	if _, _, err := busclient.Init(ctx, hostConfig); err != nil {
		t.Fatal(err)
	}
	hostLogs := &syncBuffer{}
	host, err := busclient.Connect(hostConfig, log.New(hostLogs, "host: ", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	var submitted busclient.SubmitResult
	for ctx.Err() == nil {
		submitted, err = host.Submit(ctx, busclient.SubmitInput{Agent: "claude", Selector: []wire.Requirement{{Key: "gpu", Operator: wire.OpExists}},
			Prompt: "hello from the host", Parts: []wire.Part{{Raw: wire.StdBytes("a,b\n"), Filename: "data.csv"}},
			Credentials: []wire.TaskCredential{{Name: "deploy-key", File: "id_ed25519"}}, Outputs: []wire.ExpectedOutput{{Name: "big.bin"}},
			EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
		if err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("submit never placed: %v", err)
	}
	if submitted.Pool != "pool-a" {
		t.Fatalf("placed in %q, want pool-a", submitted.Pool)
	}
	awaited, err := host.Await(ctx, submitted.RunID, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if awaited.Status.State != wire.TaskStateCompleted || awaited.Task == nil || len(awaited.Task.Artifacts) != 4 || awaited.Task.Artifacts[0].Parts[0].Text != "done" {
		t.Fatalf("await = %+v; want the receiver's completed result", awaited)
	}
	// The result references each output it returned with the sha256 and size the host verified, then the transcript.
	for i, output := range awaited.Outputs {
		artifact := awaited.Task.Artifacts[1+i]
		var reference wire.StreamedReference
		if artifact.ArtifactID != output.Name || artifact.Name != output.Name || len(artifact.Parts) != 1 || artifact.Parts[0].MediaType != wire.ReferenceMediaType ||
			json.Unmarshal(artifact.Parts[0].Data, &reference) != nil || reference != (wire.StreamedReference{SHA256: output.SHA256, Size: output.Size}) {
			t.Fatalf("artifact %d is %+v; want a reference to %s with its sha256 and size", 1+i, artifact, output.Name)
		}
	}
	if transcript := awaited.Task.Artifacts[3]; transcript.ArtifactID != wire.TranscriptArtifact || string(transcript.Parts[0].Data) != "{}" {
		t.Fatalf("last artifact %+v; want the transcript's reference", transcript)
	}
	// The plugin's outputs cross the link in pieces and the feed in chunks the receiver signs; the host joins and verifies them.
	if len(awaited.Outputs) != 2 || awaited.Outputs[0].Name != "big.bin" || !bytes.Equal(awaited.Outputs[0].Data, bytes.Repeat([]byte("b"), 2<<20+1)) ||
		awaited.Outputs[1].Name != "empty" || len(awaited.Rejected) != 0 ||
		len(awaited.NotReturned) != 1 || awaited.NotReturned[0] != (wire.UnreturnedOutput{Name: "link", Size: 4, Reason: "rejected: symlink"}) {
		t.Fatalf("outputs %d, not returned %+v, rejected %+v; want big.bin and empty verified and the link refused", len(awaited.Outputs), awaited.NotReturned, awaited.Rejected)
	}
	otherConfig := busclient.Config{Bundle: otherBundle, HostKey: filepath.Join(dir, "other.key"), StateDir: filepath.Join(dir, "other-state"), CACert: caCert(bucket.ca)}
	if _, _, err := busclient.Init(ctx, otherConfig); err != nil {
		t.Fatal(err)
	}
	other, err := busclient.Connect(otherConfig, log.New(hostLogs, "other: ", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if seen, err := other.Await(ctx, submitted.RunID, 20*time.Second); err != nil || seen.Status.State != wire.TaskStateCompleted {
		t.Fatalf("another host of the tenant: await = %+v, %v; want the run found through its echo", seen, err)
	}
	var runs []*pluginsdk.Run
	var configured pluginsdk.Settings
	for _, record := range read() {
		switch record.Call {
		case "dispatch":
			runs = append(runs, record.Run)
		case "configure":
			configured = record.Settings
		}
	}
	if len(runs) != 1 || runs[0].ID != submitted.RunID || string(runs[0].Prompt) == "" ||
		len(runs[0].Inputs) != 1 || runs[0].Inputs[0].Name != "data.csv" || string(runs[0].Inputs[0].Data) != "a,b\n" ||
		!reflect.DeepEqual(runs[0].Credentials, []pluginsdk.Secret{{Name: "anthropic-api-key", Env: "ANTHROPIC_API_KEY", Value: []byte(credentialText)}, {Name: "deploy-key", File: "id_ed25519", Value: []byte(deployText)}}) ||
		!strings.Contains(string(runs[0].Prompt), "Input files: /fake/inputs/data.csv.") ||
		!strings.Contains(string(runs[0].Prompt), "This run's credentials are anthropic-api-key, deploy-key, github-token (not supplied).") {
		t.Fatalf("plugin runs %+v; want one dispatch with the variable's value under the agent's target, the task credential, the input, and the unresolvable credential named not supplied", runs)
	}
	if !slices.Equal(submitted.Unsupplied, []string{"github-token"}) {
		t.Fatalf("submit unsupplied %v; want the optional credential the host could not resolve", submitted.Unsupplied)
	}
	if configured.Credential != platformText || configured.Pool != "pool-a" || configured.Agent != "claude" || strings.Contains(string(configured.Config), "credential") {
		t.Fatalf("plugin configured with %+v; want the source's platform credential, the profile's settings and no credential key", configured)
	}
	for _, secret := range []string{credentialText, platformText, deployText, "github-token-never-read"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("receiver or plugin logs carry a credential:\n%s", logs.String())
		}
		if strings.Contains(hostLogs.String(), secret) {
			t.Fatalf("host logs carry a credential:\n%s", hostLogs.String())
		}
	}

	if _, err := host.Submit(ctx, busclient.SubmitInput{Agent: "claude", Selector: []wire.Requirement{{Key: "gpu", Operator: wire.OpDoesNotExist}},
		Prompt: "nowhere to run", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)}); err == nil {
		t.Fatal("placed a task no plugin's labels satisfy")
	}
	inlineCapRoundTrip(t, ctx, bucket, host, read, logs, hostLogs)
	plainConfig := busclient.Config{Bundle: plainBundle, HostKey: filepath.Join(dir, "plain.key"), StateDir: filepath.Join(dir, "plain-state"), CACert: caCert(bucket.ca)}
	if _, _, err := busclient.Init(ctx, plainConfig); err != nil {
		t.Fatal(err)
	}
	plain, err := busclient.Connect(plainConfig, log.New(hostLogs, "plain: ", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	s3RoundTrip(t, ctx, bucket, host, plain, logs, hostLogs)
	// A plugin crash stops the receiver, which starts no other plugin process.
	crashed := read()[0].PID
	if err := syscall.Kill(crashed, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ran:
		if err == nil || err.Error() != "plugin fake exited" {
			t.Fatalf("receiver run after a plugin crash = %v; want the plugin named", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("receiver kept running after its plugin crashed; logs:\n%s", logs.String())
	}
	for _, record := range read() {
		if record.PID != crashed {
			t.Fatalf("a plugin process %d started after the crash", record.PID)
		}
	}
}

func inlineCapRoundTrip(t *testing.T, ctx context.Context, bucket *s3Store, host *busclient.Host, read func() []pluginRecord, logs, hostLogs *syncBuffer) {
	input := bytes.Repeat([]byte("dataset "), 250)
	submitted, err := host.Submit(ctx, busclient.SubmitInput{Agent: "claude", Selector: []wire.Requirement{{Key: "gpu", Operator: wire.OpExists}}, Prompt: "use the dataset",
		Parts: []wire.Part{{Raw: input, Filename: "dataset.bin"}}, EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	awaited, err := host.Await(ctx, submitted.RunID, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if awaited.Status.State != wire.TaskStateCompleted {
		t.Fatalf("await = %+v; want completed; logs:\n%s\n%s", awaited, logs.String(), hostLogs.String())
	}
	var pluginRun *pluginsdk.Run
	for _, record := range read() {
		if record.Call == "dispatch" && record.Run.ID == submitted.RunID {
			pluginRun = record.Run
		}
	}
	if pluginRun == nil || len(pluginRun.Fetches) != 1 || pluginRun.Fetches[0].Name != "dataset.bin" || pluginRun.Fetches[0].Size != int64(len(input)) ||
		pluginRun.Fetches[0].SHA256 != hexSHA(input) || !strings.Contains(string(pluginRun.Prompt), "Input files: /fake/inputs/dataset.bin.") {
		t.Fatalf("plugin run %+v does not receive dataset.bin as the agent's input", pluginRun)
	}
	response, err := bucket.client.Get(pluginRun.Fetches[0].URL)
	if err != nil {
		t.Fatal(err)
	}
	fetched, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if !bytes.Equal(fetched, input) {
		t.Fatalf("the fetch's URL served %d bytes (%s); want the input", len(fetched), response.Status)
	}
}

// largeInput is the input whose presence makes the test plugin leave large.bin, over the pool's output limit.
const largeInput = "large-dataset.bin"

// s3RoundTrip runs a turn with a 5 MiB S3 input, whose presence makes the plugin leave large.bin, over the pool's output
// limit: the receiver uploads it under the run's policy, result downloads it with a matching hash and cleans the run's
// prefix, and the small undeclared outputs return inline. From a host without a storage credential the same run has
// no policy, and large.bin exceeds the output limit.
func s3RoundTrip(t *testing.T, ctx context.Context, bucket *s3Store, host, plain *busclient.Host, logs, hostLogs *syncBuffer) {
	input := bytes.Repeat([]byte("dataset "), 5<<20/8)
	path := filepath.Join(t.TempDir(), largeInput)
	if err := os.WriteFile(path, input, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	large := bytes.Repeat([]byte("L"), operator.DefaultOutputLimit+1)
	submitted, err := host.Submit(ctx, busclient.SubmitInput{Agent: "claude", Selector: []wire.Requirement{{Key: "gpu", Operator: wire.OpExists}}, Prompt: "use the dataset",
		S3Inputs: []busclient.S3File{{Name: largeInput, Body: file}}, Outputs: []wire.ExpectedOutput{{Name: "large.bin"}},
		EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	awaited, err := host.Await(ctx, submitted.RunID, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	key := wire.S3OutputKey("tenant-a", submitted.RunID, "large.bin")
	if awaited.Status.State != wire.TaskStateCompleted || !slices.Equal(awaited.Stored, []wire.ReturnedOutput{{Name: "large.bin", SHA256: hexSHA(large), Size: int64(len(large)), Key: key}}) {
		t.Fatalf("await = %+v; want the large output listed through the bucket; logs:\n%s\n%s", awaited, logs.String(), hostLogs.String())
	}
	var inline []string
	for _, output := range awaited.Outputs {
		inline = append(inline, output.Name)
	}
	if !slices.Equal(inline, []string{"big.bin", "empty"}) {
		t.Fatalf("inline outputs %v; want the undeclared files within the limit", inline)
	}
	dir := t.TempDir()
	downloaded, rejected, err := host.DownloadOutputs(ctx, submitted.RunID, awaited, dir)
	if err != nil || len(rejected) != 0 || len(downloaded) != 1 || downloaded[0].SHA256 != hexSHA(large) {
		t.Fatalf("downloaded %+v, rejected %+v, %v", downloaded, rejected, err)
	}
	if written, err := os.ReadFile(filepath.Join(dir, "large.bin")); err != nil || !bytes.Equal(written, large) {
		t.Fatalf("downloaded %d bytes, %v", len(written), err)
	}
	if bucket.store != nil {
		for object := range bucket.store.ListObjects(ctx, s3Bucket, minio.ListObjectsOptions{Prefix: wire.S3Prefix("tenant-a", submitted.RunID), Recursive: true}) {
			t.Fatalf("%s survived the run's cleanup", object.Key)
		}
	}
	for _, text := range []string{logs.String(), hostLogs.String()} {
		if strings.Contains(text, "X-Amz-Signature") {
			t.Fatalf("logs hold a presigned URL:\n%s", text)
		}
	}
	// Without storage: the same input inline, no policy, and the large file over the limit.
	submitted, err = plain.Submit(ctx, busclient.SubmitInput{Agent: "claude", Selector: []wire.Requirement{{Key: "gpu", Operator: wire.OpExists}}, Prompt: "use the dataset",
		Parts: []wire.Part{{Raw: wire.StdBytes("a,b\n"), Filename: largeInput}}, Outputs: []wire.ExpectedOutput{{Name: "large.bin"}},
		EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if awaited, err = plain.Await(ctx, submitted.RunID, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if awaited.Status.State != wire.TaskStateFailed || len(awaited.Stored) != 0 || !slices.Contains(awaited.NotReturned, wire.UnreturnedOutput{Name: "large.bin", Size: int64(len(large)), Reason: "exceeds output limit"}) {
		t.Fatalf("await without storage = %+v; want large.bin over the output limit; logs:\n%s\n%s", awaited, logs.String(), hostLogs.String())
	}
}

const s3Bucket = "wherry-test"

// s3Store is the TLS S3 boundary used by the round trip, with keys the pair the operator records for the tenant; store
// is set for the optional real S3 oracle. ca is the PEM of the store's CA, which each party's ca_cert holds beside the
// broker's.
type s3Store struct {
	endpoint string
	keys     operator.StorageKeys
	store    *minio.Client
	client   *http.Client
	ca       string
}

// s3Oracle starts the proxy, whose certificate the test's configurations trust through ca_cert. Nil without
// WHERRY_S3_TEST_ENDPOINT.
func s3Oracle(t *testing.T) *s3Store {
	t.Helper()
	target := os.Getenv("WHERRY_S3_TEST_ENDPOINT")
	if target == "" {
		t.Log("WHERRY_S3_TEST_ENDPOINT not set: no real S3 leg")
		return nil
	}
	keys := make([]string, 2)
	for i, path := range []string{os.Getenv("WHERRY_S3_TEST_ACCESS_KEY_FILE"), os.Getenv("WHERRY_S3_TEST_SECRET_KEY_FILE")} {
		key, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = strings.TrimSpace(string(key))
	}
	parsed, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	// written are the bucket's keys this test PUT through the proxy, deleted when it ends.
	var mu sync.Mutex
	written := map[string]bool{}
	proxy := httptest.NewTLSServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		if key, ok := strings.CutPrefix(r.In.URL.Path, "/"+s3Bucket+"/"); ok && r.In.Method == http.MethodPut && key != "" {
			mu.Lock()
			written[key] = true
			mu.Unlock()
		}
		r.SetURL(parsed)
		r.Out.Host = r.In.Host
	}})
	t.Cleanup(proxy.Close)
	store, err := minio.New(parsed.Host, &minio.Options{Creds: credentials.NewStaticV4(keys[0], keys[1], ""), BucketLookup: minio.BucketLookupPath})
	if err != nil {
		t.Fatal(err)
	}
	if exists, err := store.BucketExists(context.Background(), s3Bucket); err != nil {
		t.Fatal(err)
	} else if !exists {
		if err := store.MakeBucket(context.Background(), s3Bucket, minio.MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for key := range written {
			if err := store.RemoveObject(context.Background(), s3Bucket, key, minio.RemoveObjectOptions{}); err != nil {
				t.Errorf("remove %s: %v", key, err)
			}
		}
	})
	return &s3Store{endpoint: proxy.URL, keys: operator.StorageKeys{AccessKey: keys[0], SecretKey: keys[1]}, store: store, client: proxy.Client(), ca: serverCA(proxy)}
}

// serverCA is the PEM of server's certificate, a ca_cert holding which trusts it.
func serverCA(server *httptest.Server) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
}

func fallbackS3(t *testing.T) *s3Store {
	t.Helper()
	var mu sync.Mutex
	objects := map[string][]byte{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("location") {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, "<LocationConstraint></LocationConstraint>")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			objects[r.URL.Path], _ = io.ReadAll(r.Body)
			w.Header().Set("ETag", `"test"`)
		case http.MethodPost:
			if !r.URL.Query().Has("delete") {
				storePost(objects, w, r)
				return
			}
			var request struct {
				Objects []struct{ Key string } `xml:"Object"`
			}
			if err := xml.NewDecoder(r.Body).Decode(&request); err != nil {
				http.Error(w, "delete request", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, "<DeleteResult>")
			for _, object := range request.Objects {
				delete(objects, "/"+s3Bucket+"/"+object.Key)
				fmt.Fprintf(w, "<Deleted><Key>%s</Key></Deleted>", object.Key)
			}
			fmt.Fprint(w, "</DeleteResult>")
		case http.MethodGet:
			if r.URL.Query().Has("list-type") {
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
				for path, data := range objects {
					key := strings.TrimPrefix(path, "/"+s3Bucket+"/")
					if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
						fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", key, len(data))
					}
				}
				fmt.Fprint(w, "</ListBucketResult>")
				return
			}

			data, ok := objects[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("ETag", `"test"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Write(data)
		default:
			http.Error(w, "method", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	return &s3Store{endpoint: server.URL, keys: operator.StorageKeys{AccessKey: "AKIAROUNDTRIPACCESS", SecretKey: "roundtrip-secret-key-value"}, client: server.Client(), ca: serverCA(server)}
}

// storePost handles a policy upload for an in-process store: the form's key names the object under the bucket path and
// file, last, holds its bytes.
func storePost(objects map[string][]byte, w http.ResponseWriter, r *http.Request) {
	reader, err := r.MultipartReader()
	if err != nil {
		http.Error(w, "form", http.StatusBadRequest)
		return
	}
	key, data := "", []byte(nil)
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil || data != nil {
			http.Error(w, "form", http.StatusBadRequest)
			return
		}
		value, _ := io.ReadAll(part)
		switch part.FormName() {
		case "file":
			data = value
		case "key":
			key = string(value)
		}
	}
	if key == "" || data == nil {
		http.Error(w, "form", http.StatusBadRequest)
		return
	}
	objects[r.URL.Path+key] = data
	w.WriteHeader(http.StatusNoContent)
}

func hexSHA(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// A plugin that writes its platform credential through its logger, on stdout and on stderr, and returns it in its
// configure error leaves the receiver's log and its configuration error with the value redacted.
func TestPlatformCredentialIsRedactedFromTheReceiverLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cluster, ca := tlsCluster(t)
	address := cluster.ListenAddrs()[0]
	service := &operator.Service{Operator: connectTLS(t, address, ca, "wherry.operator", "operator-password"),
		Broker: address, DeliveryCeiling: 10, LockCeilingMS: 60000}
	terms := operator.Terms{Agents: []operator.AgentTerms{{Name: "claude"}}, DefaultAgent: "claude", DeliveryLimit: 5, LockDurationMS: 15000, ProducerByteRate: 1 << 20, RequestPercentage: 50}
	config := operator.ReceiverConfig{Receiver: "receiver-a", Pool: "pool-a", Profiles: []operator.ProfileSettings{
		{Name: "fake", Plugin: "fake", Agent: "claude", Config: map[string]any{"credential": "fake-token", "log_credential": true}},
	}, PluginSHA256: map[string]string{"fake": fakeSHA256}}
	dir := t.TempDir()
	bundlePath := filepath.Join(dir, "receiver.yaml")
	if _, err := service.PoolApplied(ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	if err := service.ReceiverAdd(ctx, config, service.Broker, bundlePath); err != nil {
		t.Fatal(err)
	}
	bundle, err := operator.ReadBundle(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHERRY_REDACTION_PLATFORM", platformText+"\n")
	plugins := &plugins{dir: pluginDir, credentials: map[string]credential.Source{"fake-token": {Env: "WHERRY_REDACTION_PLATFORM"}},
		running: map[string]*pluginsdk.Process{}}
	defer plugins.close()
	logs := &syncBuffer{}
	r, err := receiver.New(bundle, testRoots(t), filepath.Join(dir, "state"), 0, plugins.profile, log.New(logs, "receiver: ", 0), prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	plugins.logs, plugins.hold = r.PluginLogs(logs), r.HoldPlatformCredential
	marker := signed.RedactionMarker(nil, "fake-token")
	if err := r.Run(ctx); err == nil || !strings.Contains(err.Error(), "refused credential "+marker) || strings.Contains(err.Error(), platformText) {
		t.Fatalf("receiver run = %v; want the configure error with the credential redacted", err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		output := logs.String()
		if strings.Contains(output, platformText) {
			t.Fatalf("receiver log holds the platform credential:\n%s", output)
		}
		if strings.Contains(output, "configured: credential="+marker) && strings.Contains(output, "[ERROR] raw "+marker) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver log lacks the plugin's redacted log and stderr lines:\n%s", output)
		}
	}
}
