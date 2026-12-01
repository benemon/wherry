package client

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/benemon/wherry/internal/credential"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/signed"
	"github.com/benemon/wherry/internal/trust"
	"github.com/benemon/wherry/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config is the on-disk wherry host configuration. Credentials maps a
// credential name to the source of its value. Git names the credential and
// host key a task cloning under each URL prefix takes. InputRoots are the
// directories the MCP server sends inputs from. Storage maps a pool to the credentials of its bucket. Tracing writes
// the host's spans to its tenant's trace topic; off by default. CACert is the PEM of the CA the host's Kafka and S3
// connections trust beside the machine's trust store; empty for the trust store alone. Path is the file the
// configuration was loaded from, which the hint on an unknown authority names. Roots is the pool LoadConfig built from
// CACert, the machine's trust store plus the CA, carried to Connect so it is built once per load; a Config built in
// code leaves it nil and Connect builds it.
type Config struct {
	Bundle      string                       `yaml:"bundle"`
	HostKey     string                       `yaml:"host_key,omitempty"`
	StateDir    string                       `yaml:"state_dir,omitempty"`
	CACert      string                       `yaml:"ca_cert,omitempty"`
	Credentials map[string]credential.Source `yaml:"credentials,omitempty"`
	Git         []GitCredential              `yaml:"git,omitempty"`
	Storage     map[string]StorageConfig     `yaml:"storage,omitempty"`
	InputRoots  []string                     `yaml:"input_roots,omitempty"`
	Tracing     bool                         `yaml:"tracing,omitempty"`
	Path        string                       `yaml:"-"`
	Roots       *x509.CertPool               `yaml:"-"`
}

// ca is where config's ca_cert lives, for the hint on an unknown authority.
func (config Config) ca() operator.CASetting {
	return operator.CASetting{File: config.Path, Set: config.CACert != ""}
}

// GitCredential gives a task whose git remote starts with URL the credential Credential and, for ssh, the known_hosts
// file HostKey.
type GitCredential struct {
	URL        string `yaml:"url"`
	Credential string `yaml:"credential,omitempty"`
	HostKey    string `yaml:"host_key,omitempty"`
}

// StorageConfig names the credentials holding the host's S3 access key and secret key for a pool's bucket.
type StorageConfig struct {
	AccessKey string `yaml:"access_key"`
	SecretKey string `yaml:"secret_key"`
}

// ConfigDir is $XDG_CONFIG_HOME/wherry, by default ~/.config/wherry on every OS: it holds the host's bundle.yaml,
// host.key and config.yaml.
func ConfigDir() (string, error) {
	return xdgDir("XDG_CONFIG_HOME", ".config")
}

// StateDir is $XDG_STATE_HOME/wherry, by default ~/.local/state/wherry on every OS.
func StateDir() (string, error) {
	return xdgDir("XDG_STATE_HOME", filepath.Join(".local", "state"))
}

func xdgDir(variable, fallback string) (string, error) {
	if dir := os.Getenv(variable); dir != "" {
		return filepath.Join(dir, "wherry"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, fallback, "wherry"), nil
}

// DefaultConfigPath returns the per-user default path.
func DefaultConfigPath() (string, error) {
	dir, err := ConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config.yaml"), nil
}

// Paths are the files a host configuration takes when it names none; Config is its absolute path and Default says it is
// the default configuration.
type Paths struct {
	Config, Bundle, HostKey, StateDir string
	Default                           bool
}

// DefaultPaths derives the bundle, host key and state directory of the configuration at path: the default configuration,
// whose absolute path equals DefaultConfigPath's or is the same existing file (no symlink resolved), keeps the
// configuration directory's files, since deriving them would give an existing host a second key, and any other takes its
// own path plus .bundle.yaml, .host.key and .state, nothing stripped.
func DefaultPaths(path string) (Paths, error) {
	path, err := absolute(path)
	if err != nil {
		return Paths{}, err
	}
	standard, err := DefaultConfigPath()
	if err != nil {
		return Paths{}, err
	}
	if standard, err = absolute(standard); err != nil {
		return Paths{}, err
	}
	if path != standard && !sameExistingFile(path, standard) {
		return Paths{Config: path, Bundle: path + ".bundle.yaml", HostKey: path + ".host.key", StateDir: path + ".state"}, nil
	}
	dir, err := ConfigDir()
	if err != nil {
		return Paths{}, err
	}
	state, err := StateDir()
	if err != nil {
		return Paths{}, err
	}
	return Paths{Config: path, Bundle: filepath.Join(dir, "bundle.yaml"), HostKey: filepath.Join(dir, "host.key"), StateDir: state, Default: true}, nil
}

// absolute is path with ~ expanded and made absolute, symlinks kept.
func absolute(path string) (string, error) {
	path, err := ExpandHome(path)
	if err != nil {
		return "", err
	}
	return filepath.Abs(path)
}

// sameExistingFile reports whether a and b both exist and are one file.
func sameExistingFile(a, b string) bool {
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(infoA, infoB)
}

// LoadConfig decodes the config at path, defaulting host_key and state_dir to DefaultPaths' for path, and refusing a
// ca_cert from which Go appends no certificate.
func LoadConfig(path string) (Config, error) {
	path, err := ExpandHome(path)
	if err != nil {
		return Config{}, err
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	if err := operator.RefuseCAFile(path, encoded); err != nil {
		return Config{}, err
	}
	var config Config
	if err := operator.DecodeYAML(encoded, &config); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	if config.Bundle == "" {
		return Config{}, errors.New("config requires bundle")
	}
	config.Path = path
	if config.Roots, err = operator.ConfigRootPool(path, config.CACert); err != nil {
		return Config{}, err
	}
	if config.HostKey == "" || config.StateDir == "" {
		paths, err := DefaultPaths(path)
		if err != nil {
			return Config{}, err
		}
		if config.HostKey == "" {
			config.HostKey = paths.HostKey
		}
		if config.StateDir == "" {
			config.StateDir = paths.StateDir
		}
	}
	for _, path := range []*string{&config.Bundle, &config.HostKey, &config.StateDir} {
		if *path, err = ExpandHome(*path); err != nil {
			return Config{}, err
		}
	}
	for name, source := range config.Credentials {
		if err := source.Validate(); err != nil {
			return Config{}, fmt.Errorf("config credential %s: %w", name, err)
		}
		if source.File, err = ExpandHome(source.File); err != nil {
			return Config{}, err
		}
		config.Credentials[name] = source
	}
	for i, entry := range config.Git {
		if !strings.HasPrefix(entry.URL, "https://") && !strings.HasPrefix(entry.URL, "ssh://") {
			return Config{}, fmt.Errorf("config git url %s must start with https:// or ssh://", entry.URL)
		}
		if slices.ContainsFunc(config.Git[:i], func(other GitCredential) bool { return other.URL == entry.URL }) {
			return Config{}, fmt.Errorf("config git url %s is listed twice", entry.URL)
		}
		if _, configured := config.Credentials[entry.Credential]; entry.Credential != "" && !configured {
			return Config{}, fmt.Errorf("config git url %s names credential %s, which credentials does not configure", entry.URL, entry.Credential)
		}
		if entry.HostKey != "" {
			if config.Git[i].HostKey, err = ExpandHome(entry.HostKey); err != nil {
				return Config{}, err
			}
			if _, err := os.ReadFile(config.Git[i].HostKey); err != nil {
				return Config{}, fmt.Errorf("config git url %s: host_key is not a readable file", entry.URL)
			}
		}
	}
	for pool, storage := range config.Storage {
		if storage.AccessKey == "" || storage.SecretKey == "" {
			return Config{}, fmt.Errorf("config storage of pool %s requires access_key and secret_key", pool)
		}
		for _, key := range [][2]string{{"access_key", storage.AccessKey}, {"secret_key", storage.SecretKey}} {
			if _, configured := config.Credentials[key[1]]; !configured {
				return Config{}, fmt.Errorf("config storage of pool %s: %s names credential %s, which credentials does not configure", pool, key[0], key[1])
			}
		}
	}
	for i, root := range config.InputRoots {
		if config.InputRoots[i], err = ExpandHome(root); err != nil {
			return Config{}, err
		}
		if !filepath.IsAbs(config.InputRoots[i]) {
			return Config{}, fmt.Errorf("config input root %s must be absolute", root)
		}
		if info, err := os.Stat(config.InputRoots[i]); err != nil || !info.IsDir() {
			return Config{}, fmt.Errorf("config input root %s does not exist or is not a directory", root)
		}
	}
	return config, nil
}

// Init creates the host key if it is missing and registers it on the host's key topic, returning its key ID and the
// terms of every pool the host's tenant is entitled to.
func Init(ctx context.Context, config Config) (string, map[string]operator.Terms, error) {
	if _, err := os.Stat(config.HostKey); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(config.HostKey), 0o700); err != nil {
			return "", nil, err
		}
		if _, err := trust.GenerateSigningKeyFile(config.HostKey); err != nil {
			return "", nil, err
		}
	}
	host, err := Connect(config, log.New(io.Discard, "", 0))
	if err != nil {
		return "", nil, err
	}
	defer host.Close()
	keyID, err := host.Register(ctx)
	if err != nil {
		return "", nil, err
	}
	state, err := host.reader.Load(ctx)
	if err != nil {
		return "", nil, err
	}
	pools := map[string]operator.Terms{}
	for pool := range state.Entitlements[host.tenant] {
		pools[pool] = state.Pools[pool]
	}
	return keyID, pools, nil
}

// pingTimeout bounds Connect's first exchange with the broker; franz-go bounds each dial and request at 10 s.
var pingTimeout = 30 * time.Second

// Connect opens the bundle's TLS and SCRAM-SHA-512 Kafka connection as its host principal, verifying the broker, and
// later each pool's bucket, against the machine's trust store plus config's ca_cert; the host logs to logger.
func Connect(config Config, logger *log.Logger) (*Host, error) {
	// LoadConfig built the pool; a Config built in code gets it here.
	roots := config.Roots
	if roots == nil {
		var err error
		if roots, err = operator.ConfigRootPool(config.Path, config.CACert); err != nil {
			return nil, err
		}
	}
	bundle, flag, err := connectBundle(config.Bundle, roots)
	if err != nil {
		return nil, operator.ExplainUnknownAuthority(err, config.ca())
	}
	// The password is the one T-H0 found every broker accepts, for the life of the process.
	opts, err := operator.BundleKafkaOpts(bundle, roots)
	if err != nil {
		return nil, fmt.Errorf("bundle: %w", err)
	}
	// Aborted transactions are a fenced holder's writes and must never be read.
	kafka, err := kgo.NewClient(append(opts, kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.WithHooks(refusedLogin{logger}))...)
	if err != nil {
		return nil, err
	}
	host, err := NewHost(kafka, nil, bundle.Principal, config.StateDir, config.Credentials, config.Git, logger)
	if err != nil {
		kafka.Close()
		return nil, err
	}
	host.roots = roots
	// The first exchange with the broker, so a certificate the connection does not trust fails here.
	ping, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	if err := kafka.Ping(ping); err != nil {
		kafka.Close()
		return nil, operator.ExplainUnknownAuthority(err, config.ca())
	}
	if host.key, err = operator.RecoverKey(context.Background(), kafka, signed.HostOwner(host.tenant, host.host), operator.HostTopic(host.tenant, host.host), config.HostKey); err != nil {
		kafka.Close()
		return nil, fmt.Errorf("load host key: %w", err)
	}
	host.storage, host.bundleStorage = config.Storage, bundle.Storage
	if config.Tracing {
		if err := host.Trace(); err != nil {
			kafka.Close()
			return nil, fmt.Errorf("tracing: %w", err)
		}
	}
	host.bundlePath, host.connectedWith = config.Bundle, flag
	if err := host.syncSCRAM(context.Background(), false, func(event SCRAMEvent) { logger.Print(event) }); err != nil {
		host.Close()
		return nil, err
	}
	return host, nil
}

// RotateKey replaces the host key with a new one and returns the old and new key IDs. It refuses while a run this host
// submitted has not ended, since receivers admit a task only under its host's current key.
func RotateKey(ctx context.Context, config Config) (string, string, error) {
	host, err := Connect(config, log.New(io.Discard, "", 0))
	if err != nil {
		return "", "", err
	}
	defer host.Close()
	runs, err := host.Runs(ctx)
	if err != nil {
		return "", "", err
	}
	var unfinished []string
	for _, run := range runs.Runs {
		path, _ := host.runPath(run.RunID)
		if _, err := os.Stat(path); err == nil && !wire.Terminal(run.Status.State) {
			unfinished = append(unfinished, run.RunID)
		}
	}
	if len(unfinished) > 0 {
		slices.Sort(unfinished)
		return "", "", fmt.Errorf("runs %s have not ended; rotate the key once they have, with every other wherry process of this host (the MCP server, any wherry result) stopped", strings.Join(unfinished, ", "))
	}
	old := host.key
	next, err := operator.RotateKey(ctx, host.kafka, signed.HostOwner(host.tenant, host.host), operator.HostTopic(host.tenant, host.host), config.HostKey, old)
	if err != nil {
		return "", "", err
	}
	return signed.KeyID(old.Public().(ed25519.PublicKey)), signed.KeyID(next.Public().(ed25519.PublicKey)), nil
}

// ExpandHome expands a leading ~ or ~/ to the user's home directory.
func ExpandHome(path string) (string, error) {
	if path != "~" && !strings.HasPrefix(path, "~/") {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if path == "~" {
		return home, nil
	}
	return filepath.Join(home, strings.TrimPrefix(path, "~/")), nil
}
