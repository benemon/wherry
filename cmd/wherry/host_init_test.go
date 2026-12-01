package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/credential"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/signed"
	"github.com/benemon/wherry/internal/trust"
	"github.com/benemon/wherry/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

// initHost is host-a of tenant-a on a TLS kfake cluster, added but not initialised, and its bundle where the operator
// wrote it. HOME is a temporary directory without XDG variables.
type initHost struct {
	ctx     context.Context
	service *operator.Service
	bundle  string
	dir     string
	config  string
}

func newInitHost(t *testing.T, pools map[string]operator.Terms) initHost {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	cluster, ca := tlsCluster(t)
	address := cluster.ListenAddrs()[0]
	service := &operator.Service{Operator: connectTLS(t, address, ca, "wherry.operator", "operator-password"),
		Broker: address, DeliveryCeiling: 10, LockCeilingMS: 60000}
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, variable := range []string{"XDG_CONFIG_HOME", "XDG_STATE_HOME", "WHERRY_CONFIG"} {
		t.Setenv(variable, "")
	}
	dir := filepath.Join(home, ".config", "wherry")
	h := initHost{ctx: ctx, service: service, bundle: filepath.Join(t.TempDir(), "host-a.bundle"), dir: dir, config: filepath.Join(dir, "config.yaml")}
	if err := service.TenantAdd(ctx, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	for pool, terms := range pools {
		h.entitle(t, pool, terms)
	}
	if err := service.HostAdd(ctx, "tenant-a", "host-a", h.bundle); err != nil {
		t.Fatal(err)
	}
	// The configuration directory exists, as on a host that has run wherry before; host init hardens it.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h initHost) entitle(t *testing.T, pool string, terms operator.Terms) {
	t.Helper()
	if err := h.service.PoolApply(h.ctx, pool, terms, false); err != nil {
		t.Fatal(err)
	}
	if err := h.service.TenantPoolAdd(h.ctx, "tenant-a", pool); err != nil {
		t.Fatal(err)
	}
}

// init runs wherry host init with args and the broker's CA as --ca-cert, returning its stdout and its prompts.
func (h initHost) init(t *testing.T, args ...string) (string, string) {
	t.Helper()
	var stdout, prompts bytes.Buffer
	if err := run(append([]string{"host", "init", "--ca-cert", testCA.pem}, args...), &stdout, &prompts); err != nil {
		t.Fatalf("host init: %v\n%s", err, prompts.String())
	}
	return stdout.String(), prompts.String()
}

// keyIDOf is the key ID host init's first line, key_id=<id> registered, names.
func keyIDOf(t *testing.T, stdout string) string {
	t.Helper()
	line, _, _ := strings.Cut(stdout, "\n")
	id, ok := strings.CutPrefix(line, "key_id=")
	id, verb, _ := strings.Cut(id, " ")
	if !ok || verb != "registered" {
		t.Fatalf("host init printed %q; want key_id=<id> registered first", stdout)
	}
	return id
}

// hasRow reports whether text holds a line whose whitespace-separated fields are want.
func hasRow(text string, want ...string) bool {
	for _, line := range strings.Split(text, "\n") {
		if slices.Equal(strings.Fields(line), want) {
			return true
		}
	}
	return false
}

// written is the config init wrote, as written.
func (h initHost) written(t *testing.T) busclient.Config {
	t.Helper()
	var config busclient.Config
	if err := readYAML(h.config, &config); err != nil {
		t.Fatal(err)
	}
	return config
}

// registered fails t unless the host key topic's current key is the key in the host key file, whose ID is keyID.
func (h initHost) registered(t *testing.T, keyID string) {
	t.Helper()
	h.registeredAt(t, "host-a", filepath.Join(h.dir, "host.key"), keyID)
}

// registeredAt fails t unless host's key topic's current key is the key in the file at path, whose ID is keyID.
func (h initHost) registeredAt(t *testing.T, host, path, keyID string) {
	t.Helper()
	key, err := trust.LoadSigningKeyFile(path)
	if err != nil {
		t.Fatal(err)
	}
	owner := signed.HostOwner("tenant-a", host)
	keys, err := operator.ReadKeys(h.ctx, h.service.Operator, map[string]string{owner: operator.HostTopic("tenant-a", host)})
	if err != nil {
		t.Fatal(err)
	}
	if current := keys[owner].Current; current == nil || !current.Equal(key.Public()) || signed.KeyID(current) != keyID {
		t.Fatalf("host %s's key topic holds %v; want the host key %s registered", host, current, keyID)
	}
}

// addHost adds host to tenant-a and returns the bundle the operator wrote.
func (h initHost) addHost(t *testing.T, host string) string {
	t.Helper()
	bundle := filepath.Join(t.TempDir(), host+".bundle")
	if err := h.service.HostAdd(h.ctx, "tenant-a", host, bundle); err != nil {
		t.Fatal(err)
	}
	return bundle
}

// absent fails t when a file exists at path.
func absent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s exists (%v); want it absent", path, err)
	}
}

func agentTerms(credentials ...operator.AgentCredential) operator.Terms {
	return operator.Terms{Agents: []operator.AgentTerms{{Name: "claude", Credentials: credentials}}, DefaultAgent: "claude",
		DeliveryLimit: 5, LockDurationMS: 15000, ProducerByteRate: 1 << 20, RequestPercentage: 10}
}

func envCredential(name, variable string) operator.AgentCredential {
	return operator.AgentCredential{TaskCredential: wire.TaskCredential{Name: name, Env: variable}}
}

func fileCredential(name, file string) operator.AgentCredential {
	optional := false
	return operator.AgentCredential{TaskCredential: wire.TaskCredential{Name: name, File: file}, Required: &optional}
}

// Without a terminal init asks nothing, suggests nothing, writes the config and lists what still has no source.
func TestHostInitWithoutATerminal(t *testing.T) {
	t.Setenv("MODEL_API_KEY", "model-key-value")
	terms := agentTerms(envCredential("model", "MODEL_API_KEY"))
	terms.VCS = []string{"git.example.test"}
	terms.Storage = &operator.Storage{Endpoint: "https://s3.example.test", Bucket: "bucket-a"}
	h := newInitHost(t, map[string]operator.Terms{"pool-a": terms})
	noTerminal(t)
	stdout, prompts := h.init(t, h.bundle)
	h.registered(t, keyIDOf(t, stdout))
	for _, asked := range []string{"Source for", "found MODEL_API_KEY", "Git URL prefix", "Credential holding"} {
		if strings.Contains(prompts, asked) {
			t.Errorf("init without a terminal printed\n%s\nwant nothing asked", prompts)
		}
	}
	// MODEL_API_KEY is set, but no catalog entry reads it, so the agent is not ready until the configuration names a source.
	if !hasRow(stdout, "pool-a", "claude", "false", "model", "env:MODEL_API_KEY", "-", "missing") || !strings.Contains(stdout, "  config: "+h.config+"\n") {
		t.Errorf("init without a terminal printed\n%s\nwant the config and model's row, missing", stdout)
	}
	if want := "Warning: git_host=git.example.test has no source\nWarning: storage=pool-a has no source\n"; !strings.HasSuffix(prompts, want) {
		t.Errorf("init without a terminal printed\n%s\nwant %q last", prompts, want)
	}
	if strings.Contains(prompts, "model-key-value") {
		t.Fatal("init printed the variable's value")
	}
	if config := h.written(t); config.Bundle != filepath.Join(h.dir, "bundle.yaml") || len(config.Credentials)+len(config.Git)+len(config.Storage) != 0 {
		t.Fatalf("config %+v; want the bundle alone", config)
	}
}

// init makes an existing config it writes mode 0600.
func TestHostInitMakesAnExistingConfigPrivate(t *testing.T) {
	h := newInitHost(t, nil)
	if err := os.WriteFile(h.config, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	noTerminal(t)
	h.init(t, h.bundle)
	if info, err := os.Stat(h.config); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("config %v, %v; want mode 0600", info, err)
	}
}

// A tenant entitled to no pool gets its bundle placed and key registered, and is told to run init again.
func TestHostInitWithoutAnEntitlement(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	stdout, prompts := h.init(t, h.bundle)
	h.registered(t, keyIDOf(t, stdout))
	if _, err := operator.ReadBundle(filepath.Join(h.dir, "bundle.yaml")); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(prompts, "Warning: this host's tenant is entitled to no pool yet; run wherry host init again once the operator runs allow --tenant <tenant> --pool <pool>") {
		t.Fatalf("init printed\n%s\nwant it told to run again once entitled", prompts)
	}
}

// Without BUNDLE, init refuses a config that names none.
func TestHostInitWithoutABundle(t *testing.T) {
	noTerminal(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("WHERRY_CONFIG", "")
	err := run([]string{"host", "init"}, &bytes.Buffer{}, &bytes.Buffer{})
	if want := filepath.Join(home, ".config", "wherry", "config.yaml") + " names no bundle; run wherry host init <bundle>"; err == nil || err.Error() != want {
		t.Fatalf("init = %v; want %q", err, want)
	}
}

// Two configurations in one directory take their own bundles and host keys, named from each whole path, so they never
// come to share an identity (agb-d1hh). WHERRY_CONFIG names a configuration as --config-file does. The configuration
// directory gets no file of theirs, and the directory they sit in keeps its mode.
func TestHostInitKeepsConfigurationsApart(t *testing.T) {
	h := newInitHost(t, nil)
	bundleB := h.addHost(t, "host-b")
	noTerminal(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	a, b := filepath.Join(dir, "a.yaml"), filepath.Join(dir, "b.yaml")
	keyA, _ := h.init(t, h.bundle, "--config-file", a)
	t.Setenv("WHERRY_CONFIG", b)
	keyB, _ := h.init(t, bundleB)
	t.Setenv("WHERRY_CONFIG", "")
	if keyIDOf(t, keyA) == keyIDOf(t, keyB) {
		t.Fatalf("both configurations registered key %s; want a key each", keyIDOf(t, keyA))
	}
	for _, c := range []struct{ path, host, keyID string }{{a, "host-a", keyIDOf(t, keyA)}, {b, "host-b", keyIDOf(t, keyB)}} {
		bundle, err := operator.ReadBundle(c.path + ".bundle.yaml")
		if err != nil || bundle.Principal != operator.TenantPrincipal("tenant-a", c.host) {
			t.Fatalf("%s.bundle.yaml holds %+v, %v; want %s's bundle", c.path, bundle, err, c.host)
		}
		h.registeredAt(t, c.host, c.path+".host.key", c.keyID)
		var config busclient.Config
		if err := readYAML(c.path, &config); err != nil || config.Bundle != c.path+".bundle.yaml" || config.HostKey != "" {
			t.Fatalf("%s holds %+v, %v; want its own bundle named and host_key left to its default", c.path, config, err)
		}
	}
	for _, name := range []string{"config.yaml", "bundle.yaml", "host.key"} {
		absent(t, filepath.Join(h.dir, name))
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("%s is %v, %v; want its mode 0755 kept", dir, info.Mode(), err)
	}
}

// The default configuration keeps the configuration directory's bundle.yaml and host.key when it is named relatively or
// through a symlink, so an initialised host gets no second key; a configuration elsewhere keeps an explicit host_key.
func TestHostInitDefaultPathKeepsItsFiles(t *testing.T) {
	h := newInitHost(t, nil)
	bundleB := h.addHost(t, "host-b")
	noTerminal(t)
	t.Chdir(h.dir)
	stdout, _ := h.init(t, h.bundle, "--config-file", "config.yaml")
	h.registered(t, keyIDOf(t, stdout))
	if _, err := operator.ReadBundle(filepath.Join(h.dir, "bundle.yaml")); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link.yaml")
	if err := os.Symlink(h.config, link); err != nil {
		t.Fatal(err)
	}
	if again, _ := h.init(t, "--config-file", link); keyIDOf(t, again) != keyIDOf(t, stdout) {
		t.Fatalf("init through a symlink registered %s; want the host's key %s kept", keyIDOf(t, again), keyIDOf(t, stdout))
	}
	for _, stray := range []string{filepath.Join(h.dir, "config.yaml.host.key"), filepath.Join(h.dir, "config.yaml.bundle.yaml"), link + ".host.key", link + ".bundle.yaml"} {
		absent(t, stray)
	}
	dir := t.TempDir()
	own, keyPath := filepath.Join(dir, "own.yaml"), filepath.Join(dir, "keys", "my.key")
	if err := writeYAML(own, busclient.Config{HostKey: keyPath}); err != nil {
		t.Fatal(err)
	}
	keyB, _ := h.init(t, bundleB, "--config-file", own)
	h.registeredAt(t, "host-b", keyPath, keyIDOf(t, keyB))
	absent(t, own+".host.key")
	var config busclient.Config
	if err := readYAML(own, &config); err != nil || config.HostKey != keyPath || config.Bundle != own+".bundle.yaml" {
		t.Fatalf("%s holds %+v, %v; want host_key kept and its own bundle named", own, config, err)
	}
}

// A configuration away from the default path that names a bundle keeps it: init BUNDLE copies the bundle to that path,
// creating its directory, writes no <path>.bundle.yaml and leaves the setting as written, ~ included; a rerun keeps the
// key. The destination is checked as a derived one is: a directory there is refused before anything is written, naming
// it and the bundle setting.
func TestHostInitKeepsAnExplicitBundle(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	dir := t.TempDir()
	own, bundle := filepath.Join(dir, "own.yaml"), filepath.Join(os.Getenv("HOME"), "bundles", "mine.bundle")
	if err := writeYAML(own, busclient.Config{Bundle: "~/bundles/mine.bundle"}); err != nil {
		t.Fatal(err)
	}
	keyID, _ := h.init(t, h.bundle, "--config-file", own)
	h.registeredAt(t, "host-a", own+".host.key", keyIDOf(t, keyID))
	if contents, err := operator.ReadBundle(bundle); err != nil || contents.Principal != operator.TenantPrincipal("tenant-a", "host-a") {
		t.Fatalf("%s holds %+v, %v; want host-a's bundle copied to the bundle the configuration names", bundle, contents, err)
	}
	absent(t, own+".bundle.yaml")
	var config busclient.Config
	if err := readYAML(own, &config); err != nil || config.Bundle != "~/bundles/mine.bundle" {
		t.Fatalf("%s holds %+v, %v; want bundle kept as written", own, config, err)
	}
	if again, _ := h.init(t, h.bundle, "--config-file", own); keyIDOf(t, again) != keyIDOf(t, keyID) {
		t.Fatalf("rerun registered %s; want the host's key %s kept", keyIDOf(t, again), keyIDOf(t, keyID))
	}
	other, taken := filepath.Join(dir, "other.yaml"), filepath.Join(dir, "taken")
	if err := os.Mkdir(taken, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeYAML(other, busclient.Config{Bundle: taken}); err != nil {
		t.Fatal(err)
	}
	var stdout, prompts bytes.Buffer
	err := run([]string{"host", "init", h.bundle, "--config-file", other, "--ca-cert", testCA.pem}, &stdout, &prompts)
	if want := taken + " exists and is not the bundle of configuration " + other + "; set bundle in " + other + " to a path of its own"; err == nil || err.Error() != want {
		t.Fatalf("init = %v; want %q", err, want)
	}
	absent(t, other+".host.key")
	absent(t, other+".bundle.yaml")
	if stdout.Len() > 0 {
		t.Fatalf("init printed %q; want no key registered", stdout.String())
	}
}

// A dangling symlink at a derived destination occupies it: init refuses it before writing anything, as it does a file,
// leaving the link, and writes neither the configuration nor another derived file. A link is followed only to tell what
// it points at: one from <path>.host.key to the key this configuration already uses is its own, and a rerun keeps it.
func TestHostInitRefusesADanglingLinkAtADerivedPath(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	suffixes := map[string]string{".bundle.yaml": "bundle", ".host.key": "host_key", ".state": "state_dir"}
	for suffix, setting := range suffixes {
		t.Run(suffix, func(t *testing.T) {
			dir := t.TempDir()
			config, target := filepath.Join(dir, "config"), filepath.Join(dir, "missing")
			if err := os.Symlink(target, config+suffix); err != nil {
				t.Fatal(err)
			}
			var stdout, prompts bytes.Buffer
			err := run([]string{"host", "init", h.bundle, "--config-file", config, "--ca-cert", testCA.pem}, &stdout, &prompts)
			what := map[string]string{"bundle": "bundle", "host_key": "host key", "state_dir": "state directory"}[setting]
			if want := config + suffix + " exists and is not the " + what + " of configuration " + config + "; set " + setting + " in " + config + " to a path of its own"; err == nil || err.Error() != want {
				t.Fatalf("init = %v; want %q", err, want)
			}
			if linked, err := os.Readlink(config + suffix); err != nil || linked != target {
				t.Fatalf("%s%s reads %q, %v; want the dangling link left as it was", config, suffix, linked, err)
			}
			absent(t, config)
			absent(t, target)
			for other := range suffixes {
				if other != suffix {
					absent(t, config+other)
				}
			}
			if stdout.Len() > 0 {
				t.Fatalf("init printed %q; want no key registered", stdout.String())
			}
		})
	}
	a := filepath.Join(t.TempDir(), "a")
	keyID, _ := h.init(t, h.bundle, "--config-file", a)
	moved := filepath.Join(filepath.Dir(a), "moved.key")
	if err := os.Rename(a+".host.key", moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, a+".host.key"); err != nil {
		t.Fatal(err)
	}
	if again, _ := h.init(t, "--config-file", a); keyIDOf(t, again) != keyIDOf(t, keyID) {
		t.Fatalf("rerun through a link to the host key registered %s; want the host's key %s kept", keyIDOf(t, again), keyIDOf(t, keyID))
	}
}

// A link to the default path whose target does not exist is a configuration of its own, and stays one: the host key and
// state directory chosen beside the link before the configuration is written are the ones init uses, and it names them
// in the configuration, since once written it is the default file. Loads through either path then agree, and a rerun
// through either keeps the key; the configuration directory gets no host key.
func TestHostInitKeepsItsIdentityThroughALinkToTheDefaultPath(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(h.config, alias); err != nil {
		t.Fatal(err)
	}
	keyID, _ := h.init(t, h.bundle, "--config-file", alias)
	h.registeredAt(t, "host-a", alias+".host.key", keyIDOf(t, keyID))
	absent(t, filepath.Join(h.dir, "host.key"))
	absent(t, filepath.Join(h.dir, "bundle.yaml"))
	if _, err := operator.ReadBundle(alias + ".bundle.yaml"); err != nil {
		t.Fatal(err)
	}
	if config := h.written(t); config.Bundle != alias+".bundle.yaml" || config.HostKey != alias+".host.key" || config.StateDir != alias+".state" {
		t.Fatalf("config holds %+v; want the bundle, host_key and state_dir chosen beside %s named", config, alias)
	}
	for _, path := range []string{alias, h.config} {
		config, err := busclient.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		if config.HostKey != alias+".host.key" || config.StateDir != alias+".state" {
			t.Fatalf("LoadConfig(%s) = host_key %s, state_dir %s; want the files beside %s", path, config.HostKey, config.StateDir, alias)
		}
		if again, _ := h.init(t, "--config-file", path); keyIDOf(t, again) != keyIDOf(t, keyID) {
			t.Fatalf("rerun through %s registered %s; want the host's key %s kept", path, keyIDOf(t, again), keyIDOf(t, keyID))
		}
	}
	absent(t, filepath.Join(h.dir, "host.key"))
}

// plantPrivateValueInX5U writes a private Ed25519 JWK at path whose x5u member also holds its private d value, as
// ":<d>", which no URL parser accepts, and returns d. An error that echoes the field echoes the key.
func plantPrivateValueInX5U(t *testing.T, path string) string {
	t.Helper()
	if _, err := trust.GenerateSigningKeyFile(path); err != nil {
		t.Fatal(err)
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var members map[string]any
	if err := json.Unmarshal(encoded, &members); err != nil {
		t.Fatal(err)
	}
	d, ok := members["d"].(string)
	if !ok || d == "" {
		t.Fatalf("key file %s has no d member", path)
	}
	members["x5u"] = ":" + d
	if encoded, err = json.Marshal(members); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	return d
}

// A malformed host key fails init with an error that names the file and echoes nothing it holds: the private value
// planted in x5u reaches neither the error, nor standard output, nor standard error.
func TestHostInitMalformedHostKeyEchoesNoKeyMaterial(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	dir := t.TempDir()
	own, keyPath := filepath.Join(dir, "own.yaml"), filepath.Join(dir, "my.key")
	d := plantPrivateValueInX5U(t, keyPath)
	if err := writeYAML(own, busclient.Config{HostKey: keyPath}); err != nil {
		t.Fatal(err)
	}
	var stdout, prompts bytes.Buffer
	err := run([]string{"host", "init", h.bundle, "--config-file", own, "--ca-cert", testCA.pem}, &stdout, &prompts)
	if err == nil {
		t.Fatal("init with a malformed host key succeeded")
	}
	if !strings.Contains(err.Error(), keyPath) {
		t.Errorf("init = %s; want the key file named", strings.ReplaceAll(err.Error(), d, "<d>"))
	}
	for name, text := range map[string]string{"error": err.Error(), "standard output": stdout.String(), "standard error": prompts.String()} {
		if strings.Contains(text, d) {
			t.Errorf("init's %s echoes the host key's private value:\n%s", name, strings.ReplaceAll(text, d, "<d>"))
		}
	}
}

// Before writing anything, init refuses a derived destination that exists and is not this configuration's: another
// configuration at <path>.bundle.yaml, another host's key at <path>.host.key, or a file at <path>.state. Each is left as
// it is, as is the configuration, and no key is made. The error names the path and the setting that avoids it. A rerun on
// an initialised configuration, whose derived files it names, succeeds and keeps its key.
func TestHostInitRefusesAnotherConfigurationsFiles(t *testing.T) {
	h := newInitHost(t, nil)
	noTerminal(t)
	a := filepath.Join(t.TempDir(), "a")
	refused := func(blocking, want string) {
		t.Helper()
		before, err := os.ReadFile(blocking)
		if err != nil {
			t.Fatal(err)
		}
		var stdout, prompts bytes.Buffer
		if err := run([]string{"host", "init", h.bundle, "--config-file", a, "--ca-cert", testCA.pem}, &stdout, &prompts); err == nil || err.Error() != want {
			t.Fatalf("init = %v; want %q", err, want)
		}
		if after, err := os.ReadFile(blocking); err != nil || !bytes.Equal(before, after) {
			t.Fatalf("%s holds %q, %v; want it left as it was", blocking, after, err)
		}
		absent(t, a)
		if stdout.Len() > 0 {
			t.Fatalf("init printed %q; want no key registered", stdout.String())
		}
	}
	other := a + ".bundle.yaml"
	if err := writeYAML(other, busclient.Config{Bundle: filepath.Join(filepath.Dir(a), "other.bundle")}); err != nil {
		t.Fatal(err)
	}
	refused(other, other+" exists and is not the bundle of configuration "+a+"; set bundle in "+a+" to a path of its own")
	absent(t, a+".host.key")
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	foreign := a + ".host.key"
	if _, err := trust.GenerateSigningKeyFile(foreign); err != nil {
		t.Fatal(err)
	}
	refused(foreign, foreign+" exists and is not the host key of configuration "+a+"; set host_key in "+a+" to a path of its own")
	absent(t, other)
	if err := os.Remove(foreign); err != nil {
		t.Fatal(err)
	}
	state := a + ".state"
	if err := os.WriteFile(state, []byte("not a directory\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	refused(state, state+" exists and is not the state directory of configuration "+a+"; set state_dir in "+a+" to a path of its own")
	absent(t, other)
	absent(t, foreign)
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	keyID, _ := h.init(t, h.bundle, "--config-file", a)
	h.registeredAt(t, "host-a", foreign, keyIDOf(t, keyID))
	for _, args := range [][]string{{h.bundle, "--config-file", a}, {"--config-file", a}} {
		if again, _ := h.init(t, args...); keyIDOf(t, again) != keyIDOf(t, keyID) {
			t.Fatalf("rerun %v registered %s; want the host's key %s kept", args, keyIDOf(t, again), keyIDOf(t, keyID))
		}
	}
}

// catalogVariables are the embedded catalog's variables these tests set or clear, so the process's environment plays no
// part: google's three, and anthropic's one.
var catalogVariables = []string{"GOOGLE_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY", "GEMINI_API_KEY", "ANTHROPIC_API_KEY"}

func clearCatalogVariables(t *testing.T) {
	t.Helper()
	for _, variable := range catalogVariables {
		t.Setenv(variable, "")
	}
}

// init asks no question and writes no line for a credential whose target is a catalog variable: the host reads it where
// submits run. It still asks for an environment target no entry reads and for a file target, and reports the agent
// ready naming each credential's source or variable.
func TestHostInitAsksNothingForACatalogVariable(t *testing.T) {
	clearCatalogVariables(t)
	t.Setenv("ANTHROPIC_API_KEY", "anthropic-key-value")
	t.Setenv("MODEL_API_KEY", "model-key-value")
	anthropic := envCredential("anthropic-api-key", "ANTHROPIC_API_KEY")
	anthropic.Description = "Anthropic"
	h := newInitHost(t, map[string]operator.Terms{"pool-a": agentTerms(anthropic, envCredential("model", "MODEL_API_KEY"), fileCredential("deploy-key", "id_ed25519"))})
	// Questions come by name: deploy-key, Skip; then model, Environment variable and the found MODEL_API_KEY.
	scriptForms(t, keys(down+down+down+"\r"), keys("\r"), keys("\r"))
	stdout, out := h.init(t, h.bundle)
	h.registered(t, keyIDOf(t, stdout))
	if credentials := h.written(t).Credentials; len(credentials) != 1 || credentials["model"].Env != "MODEL_API_KEY" {
		t.Fatalf("written credentials %+v; want model's source alone, none for the catalog variable", credentials)
	}
	for _, asked := range []string{"? Anthropic", "? anthropic-api-key"} {
		if strings.Contains(out, asked) {
			t.Errorf("init asked for the catalog variable's credential:\n%s", out)
		}
	}
	for _, want := range []string{"? model  Environment variable MODEL_API_KEY", "? deploy-key (optional)  Skipped"} {
		if !strings.Contains(out, want) {
			t.Errorf("init printed\n%s\nwant %q", out, want)
		}
	}
	for _, want := range [][]string{
		{"pool-a", "claude", "true", "anthropic-api-key", "env:ANTHROPIC_API_KEY", "variable", "ready"},
		{"pool-a", "claude", "true", "model", "env:MODEL_API_KEY", "env", "ready"},
		{"pool-a", "claude", "true", "deploy-key", "file:id_ed25519", "-", "missing"},
	} {
		if !hasRow(stdout, want...) {
			t.Errorf("init printed\n%s\nwant the row %q", stdout, want)
		}
	}
	if strings.Contains(stdout+out, "anthropic-key-value") || strings.Contains(stdout+out, "model-key-value") {
		t.Fatal("init printed a variable's value")
	}
}

// A catalog agent reading several variables is not ready until one is set: the line names the variables, the entry's
// page and the one-line form of an explicit source; with one set it is ready from that variable.
func TestHostInitReportsACatalogAgentsVariables(t *testing.T) {
	clearCatalogVariables(t)
	terms := operator.Terms{Agents: []operator.AgentTerms{{Name: "google"}}, DefaultAgent: "google", DeliveryLimit: 5, LockDurationMS: 15000, ProducerByteRate: 1 << 20, RequestPercentage: 10}
	h := newInitHost(t, map[string]operator.Terms{"pool-a": terms})
	noTerminal(t)
	stdout, prompts := h.init(t, h.bundle)
	for _, variable := range []string{"GOOGLE_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY", "GEMINI_API_KEY"} {
		name := strings.ReplaceAll(strings.ToLower(variable), "_", "-")
		if !hasRow(stdout, "pool-a", "google", "false", name, "env:"+variable, "variable", "missing") {
			t.Errorf("init printed\n%s\nwant %s's row, missing", stdout, name)
		}
	}
	if want := "\n  doc: " + docURL(credentialSources) + "\n"; !strings.HasSuffix(stdout, want) {
		t.Fatalf("init printed\n%s\nwant %q last", stdout, want)
	}
	if strings.Contains(prompts, "has no source") {
		t.Fatalf("init printed\n%s\nwant no missing list for the catalog variables", prompts)
	}
	t.Setenv("GEMINI_API_KEY", "gemini-key-value")
	stdout, _ = h.init(t, h.bundle)
	if !hasRow(stdout, "pool-a", "google", "true", "gemini-api-key", "env:GEMINI_API_KEY", "variable", "ready") || strings.Contains(stdout, "doc:") {
		t.Fatalf("init printed\n%s\nwant google ready from GEMINI_API_KEY and no doc", stdout)
	}
	if credentials := h.written(t).Credentials; len(credentials) != 0 {
		t.Fatalf("written credentials %+v; want none for a detected variable", credentials)
	}
	if strings.Contains(stdout, "gemini-key-value") {
		t.Fatal("init printed the variable's value")
	}
}

// A not-ready line for a credential with an explicit env source whose variable is unset names that variable, not the
// catalog variable its target names: the explicit source wins, so setting the catalog variable cannot help. Without
// the explicit source the same credential's line names the catalog variable.
func TestHostInitNamesTheExplicitSourcesVariableOverTheCatalogs(t *testing.T) {
	t.Setenv("CODEX_API_KEY", "")
	t.Setenv("WHERRY_TEST_CODEX_SOURCE", "")
	codex := operator.AgentCredential{TaskCredential: wire.TaskCredential{Name: "codex-api-key", Env: "CODEX_API_KEY"}, Description: "OpenAI Codex"}
	pools := map[string]operator.Terms{"pool-a": {Agents: []operator.AgentTerms{{Name: "codex", Credentials: []operator.AgentCredential{codex}}}}}
	listed, err := initPools(busclient.Config{Credentials: map[string]credential.Source{"codex-api-key": {Env: "WHERRY_TEST_CODEX_SOURCE"}}}, pools)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Ready || len(listed[0].Credentials) != 1 || listed[0].Credentials[0].Source != "env" || listed[0].Credentials[0].Variable != "WHERRY_TEST_CODEX_SOURCE" || listed[0].Credentials[0].Status != "unset" {
		t.Fatalf("init pools %+v; want codex not ready on its unset env source WHERRY_TEST_CODEX_SOURCE", listed)
	}
	listed, err = initPools(busclient.Config{}, pools)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Ready || len(listed[0].Credentials) != 1 || listed[0].Credentials[0].Source != "variable" || listed[0].Credentials[0].Variable != "CODEX_API_KEY" {
		t.Fatalf("init pools %+v; want codex not ready on its catalog variable CODEX_API_KEY", listed)
	}
}

// receiver adds receiver-a to pool-a with a lab profile for agent, registers its key, publishes the pool's snapshot and a
// live advertisement, so a submit places on it.
func (h initHost) receiver(t *testing.T, ca, agent string) {
	t.Helper()
	bundle := filepath.Join(t.TempDir(), "receiver-a.bundle")
	config := operator.ReceiverConfig{Receiver: "receiver-a", Pool: "pool-a", Profiles: []operator.ProfileSettings{{Name: "lab", Plugin: "nomad", Agent: agent, Labels: map[string]string{"runtime": "exec"}}},
		PluginSHA256: map[string]string{"nomad": fakeSHA256}}
	if err := h.service.ReceiverAdd(h.ctx, config, h.service.Broker, bundle); err != nil {
		t.Fatal(err)
	}
	contents, err := operator.ReadBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	kafka := connectTLS(t, h.service.Broker, ca, contents.Principal, contents.Password)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	registration, err := signed.RegisterKey("receiver-a", key)
	if err != nil {
		t.Fatal(err)
	}
	advertisement, err := wire.SignRecord(&wire.Advertisement{Receiver: "receiver-a", Pool: "pool-a", Offers: []wire.Offer{{Profile: "lab", Agent: agent}}, Capacity: 1, AtMS: time.Now().UnixMilli()}, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range []*kgo.Record{
		{Topic: operator.ReceiverTopic("receiver-a"), Key: []byte("receiver-a"), Value: registration},
		{Topic: operator.PoolReceiversTopic("pool-a"), Key: []byte("receiver-a"), Value: advertisement},
	} {
		if err := kafka.ProduceSync(h.ctx, record).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	publishSnapshot(t, h.ctx, kafka, "pool-a", "receiver-a", key)
}

// A host initialised with the variable set, and so with no line for its credential, refuses a submit from a process
// without the variable before any record is produced, naming the variable to set and the configuration as the
// alternative.
func TestHostInitWithAVariableThenSubmitWithoutIt(t *testing.T) {
	clearCatalogVariables(t)
	t.Setenv("ANTHROPIC_API_KEY", "anthropic-key-value")
	h := newInitHost(t, map[string]operator.Terms{"pool-a": agentTerms(envCredential("anthropic-api-key", "ANTHROPIC_API_KEY"))})
	noTerminal(t)
	stdout, prompts := h.init(t, h.bundle)
	if !hasRow(stdout, "pool-a", "claude", "true", "anthropic-api-key", "env:ANTHROPIC_API_KEY", "variable", "ready") || len(h.written(t).Credentials) != 0 {
		t.Fatalf("init printed\n%s\nand wrote %+v; want the agent ready from the variable and no credential line", stdout, h.written(t).Credentials)
	}
	h.receiver(t, testCA.pem, "claude")
	config, err := busclient.LoadConfig(h.config)
	if err != nil {
		t.Fatal(err)
	}
	logs := &syncBuffer{}
	host, err := busclient.Connect(config, log.New(logs, "host: ", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	t.Setenv("ANTHROPIC_API_KEY", "")
	_, err = host.Submit(h.ctx, busclient.SubmitInput{Prompt: "work", Selector: []wire.Requirement{{Key: "runtime", Operator: wire.OpIn, Values: []string{"exec"}}},
		StartBy: time.Now().Add(time.Minute), EndBy: time.Now().Add(time.Minute)})
	want := "auth required: credential anthropic-api-key has no source: ANTHROPIC_API_KEY is unset in the process that submits, and this host's configuration names no source for it"
	if !errors.Is(err, busclient.ErrInvalidInput) || !strings.Contains(err.Error(), want) {
		t.Fatalf("submit = %v; want %q", err, want)
	}
	if entries, err := os.ReadDir(filepath.Join(config.StateDir, "runs")); err == nil && len(entries) != 0 {
		t.Fatalf("%d local run records; want none", len(entries))
	}
	admin := connectTLS(t, h.service.Broker, testCA.pem, "admin", "password")
	if records, err := readTasks(h.ctx, admin, "pool-a"); err != nil || len(records) != 0 {
		t.Fatalf("%d task records, %v; want none published", len(records), err)
	}
	if strings.Contains(logs.String()+prompts, "anthropic-key-value") {
		t.Fatal("a log or prompt carries the variable's value")
	}
}
