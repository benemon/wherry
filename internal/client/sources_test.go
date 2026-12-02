package client

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/benemon/wherry/internal/credential"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/wire"
)

// Each kind of source delivers its value byte for byte into the envelope, and no value reaches the logs.
func TestEachSourceKindIsEnveloped(t *testing.T) {
	f := newFixture(t)
	deployKey := filepath.Join(t.TempDir(), "deploy-key")
	if err := os.WriteFile(deployKey, []byte("deploy-key-value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WHERRY_TEST_MODEL_TOKEN", "model-from-env")
	f.host.credentials["model"] = credential.Source{Env: "WHERRY_TEST_MODEL_TOKEN"}
	f.host.credentials["deploy-key"] = credential.Source{File: deployKey}
	f.host.credentials["vault-token"] = credential.Source{Command: []string{"sh", "-c", `printf 'vault-from-command\n'; echo command-stderr >&2`}}
	_, task := f.admittedWith(t, []wire.TaskCredential{{Name: "deploy-key", File: "id_ed25519"}, {Name: "vault-token", Env: "VAULT_TOKEN"}})
	_, opened, err := open(t, f, task.submission.Wherry.Run, f.poolKeys["pool-a"])
	if err != nil {
		t.Fatal(err)
	}
	values := opened.Credentials
	if string(values["model"]) != "model-from-env" || string(values["deploy-key"]) != "deploy-key-value\n" || string(values["vault-token"]) != "vault-from-command\n" || len(values) != 3 {
		t.Fatalf("enveloped %q, want each source's value as it is", values)
	}
	for _, value := range []string{"model-from-env", "deploy-key-value", "vault-from-command", "command-stderr"} {
		if strings.Contains(f.logs.String(), value) {
			t.Fatalf("logs carry %q:\n%s", value, f.logs.String())
		}
	}
}

// A source that fails to resolve refuses the submission by credential name and cause alone: no value, no output of the
// command and no path reaches the error, and nothing is published.
func TestAFailingSourceIsNamedAlone(t *testing.T) {
	const secret = "source-output-never-logged"
	for name, test := range map[string]struct {
		source credential.Source
		want   string
	}{
		"env unset": {credential.Source{Env: "WHERRY_TEST_UNSET_TOKEN"}, "its environment variable is unset or empty"},
		"command fails": {credential.Source{Command: []string{"sh", "-c", "printf " + secret + "; echo " + secret + " >&2; exit 3"}},
			"its command exited with status 3"},
		"command over size":      {credential.Source{Command: []string{"sh", "-c", "yes " + secret + " | head -c 70000"}}, "its command wrote over 65536 bytes"},
		"command writes nothing": {credential.Source{Command: []string{"sh", "-c", "echo " + secret + " >&2"}}, "its command wrote nothing"},
		"command missing":        {credential.Source{Command: []string{filepath.Join(t.TempDir(), secret)}}, "its command did not start"},
		"file missing":           {credential.Source{File: filepath.Join(t.TempDir(), secret)}, "no such file or directory"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			if name == "env unset" {
				t.Setenv("WHERRY_TEST_UNSET_TOKEN", "")
			}
			f.addReceiver(t, "receiver-a", "pool-a").advertise(t, f.ctx, nil)
			f.host.credentials["model"] = test.source
			err := f.submitErr(t)
			if want := "resolve credential model: " + test.want; err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), secret) {
				t.Fatalf("submit = %v; want %q alone", err, want)
			}
			if logs := f.logs.String(); strings.Contains(logs, secret) {
				t.Fatalf("logs carry the source's output, value or path:\n%s", logs)
			}
			if records, _ := readTasks(f.ctx, f.service.Operator, "pool-a"); len(records) != 0 {
				t.Fatal("published a task whose credential did not resolve")
			}
		})
	}
}

func TestSubmitRefusesARequiredAgentCredentialWithoutASource(t *testing.T) {
	f := newFixture(t)
	f.addReceiver(t, "receiver-a", "pool-a").advertise(t, f.ctx, nil)
	delete(f.host.credentials, "model")
	_, err := f.host.Submit(f.ctx, SubmitInput{Selector: defaultSelector(), Prompt: "p", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "auth required: credential model is not in this host's configuration") {
		t.Fatalf("submit = %v; want the agent's credential named", err)
	}
	if records, _ := readTasks(f.ctx, f.service.Operator, "pool-a"); len(records) != 0 {
		t.Fatal("published a task whose agent's credential this host has no source for")
	}
}

// An optional agent credential the host has no source for is not supplied, and the submission goes ahead.
func TestSubmitGoesWithoutAnOptionalCredential(t *testing.T) {
	f := newFixture(t)
	receiver := f.addReceiver(t, "receiver-a", "pool-a")
	receiver.advertise(t, f.ctx, func(ad *wire.Advertisement) { ad.Offers = bothOffers() })
	submitted, err := f.host.Submit(f.ctx, SubmitInput{Agent: "coder", Selector: []wire.Requirement{{Key: "runtime", Operator: wire.OpIn, Values: []string{"exec"}}},
		Prompt: "p", EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if task := receiver.claim(t, f.ctx, submitted.RunID)[0]; !slices.Equal(task.submission.Wherry.Supplied, []string{"openai"}) {
		t.Fatalf("supplied %v, want openai alone", task.submission.Wherry.Supplied)
	}
	if _, values, err := open(t, f, submitted.RunID, f.poolKeys["pool-a"]); err != nil || !slices.Equal(slices.Sorted(maps.Keys(values.Credentials)), []string{"openai"}) {
		t.Fatalf("enveloped %v, %v; want openai alone", slices.Sorted(maps.Keys(values.Credentials)), err)
	}
}

// coderTask is input for agent coder, whose openai credential is required and github-token optional.
func coderTask(input SubmitInput) SubmitInput {
	input.Agent, input.Selector, input.Prompt = "coder", []wire.Requirement{{Key: "runtime", Operator: wire.OpIn, Values: []string{"exec"}}}, "p"
	input.StartBy, input.EndBy = time.Now().Add(time.Minute), time.Now().Add(time.Minute)
	return input
}

// An optional agent credential is supplied whenever this host resolves it, named in the task or not; a required one is
// supplied unnamed, a task credential with a target is no request, and nothing is left unsupplied while the host has a
// source for every credential.
func TestAnOptionalCredentialIsSuppliedWhenItResolves(t *testing.T) {
	gh := []wire.TaskCredential{{Name: "github-token", File: "gh"}}
	for name, test := range map[string]struct {
		input     SubmitInput
		supplied  []string
		enveloped []string
	}{
		"unnamed":                            {SubmitInput{}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
		"requested":                          {SubmitInput{Requested: []string{"github-token"}}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
		"requested twice":                    {SubmitInput{Requested: []string{"github-token", "github-token"}}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
		"a required one requested":           {SubmitInput{Requested: []string{"openai"}}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
		"a task credential of the name":      {SubmitInput{Credentials: gh}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
		"requested beside a task credential": {SubmitInput{Credentials: gh, Requested: []string{"github-token"}}, []string{"openai", "github-token"}, []string{"github-token", "openai"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.host.credentials["github-token"] = credential.Source{File: f.secret}
			receiver := f.addReceiver(t, "receiver-a", "pool-a")
			receiver.advertise(t, f.ctx, func(ad *wire.Advertisement) { ad.Offers = bothOffers() })
			submitted, err := f.host.Submit(f.ctx, coderTask(test.input))
			if err != nil {
				t.Fatal(err)
			}
			if submitted.Unsupplied != nil {
				t.Fatalf("unsupplied %v; want none, the host having a source for every credential", submitted.Unsupplied)
			}
			task := receiver.claim(t, f.ctx, submitted.RunID)[0]
			if binding := task.submission.Wherry; !slices.Equal(binding.Supplied, test.supplied) || !slices.Equal(binding.Credentials, test.input.Credentials) {
				t.Fatalf("supplied %v and task credentials %v; want %v and %v", binding.Supplied, binding.Credentials, test.supplied, test.input.Credentials)
			}
			_, values, err := open(t, f, submitted.RunID, f.poolKeys["pool-a"])
			if err != nil {
				t.Fatal(err)
			}
			if names := slices.Sorted(maps.Keys(values.Credentials)); !slices.Equal(names, test.enveloped) {
				t.Fatalf("enveloped %v; want %v", names, test.enveloped)
			}
			local, err := f.host.localRun(submitted.RunID)
			if err != nil {
				t.Fatal(err)
			}
			var taskCredentials []string
			for _, credential := range test.input.Credentials {
				taskCredentials = append(taskCredentials, credential.Name)
			}
			if !slices.Equal(local.TaskCredentials, taskCredentials) {
				t.Fatalf("local record task credentials %v; want %v", local.TaskCredentials, taskCredentials)
			}
		})
	}
}

// unsupplied names only the optional credentials this host could not resolve: an optional credential without a source
// is left out and the submit goes ahead, where naming it fails the submit before anything is published.
func TestUnsuppliedNamesTheOptionalCredentialsLeftOut(t *testing.T) {
	f := newFixture(t)
	receiver := f.addReceiver(t, "receiver-a", "pool-a")
	receiver.advertise(t, f.ctx, func(ad *wire.Advertisement) { ad.Offers = bothOffers() })
	submitted, err := f.host.Submit(f.ctx, coderTask(SubmitInput{}))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(submitted.Unsupplied, []string{"github-token"}) {
		t.Fatalf("unsupplied %v; want github-token, which has no source", submitted.Unsupplied)
	}
	if task := receiver.claim(t, f.ctx, submitted.RunID)[0]; !slices.Equal(task.submission.Wherry.Supplied, []string{"openai"}) {
		t.Fatalf("supplied %v; want openai alone", task.submission.Wherry.Supplied)
	}
	_, err = f.host.Submit(f.ctx, coderTask(SubmitInput{Requested: []string{"github-token"}}))
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "auth required: credential github-token is not in this host's configuration") {
		t.Fatalf("submit naming the credential = %v; want it refused auth required", err)
	}
	if records, _ := readTasks(f.ctx, f.service.Operator, "pool-a"); len(records) != 1 {
		t.Fatalf("%d tasks published; want the first alone", len(records))
	}
}

// A request for a credential the host has no source for is refused as a required one is, and a request for a name that
// is not one of the placed agent's credentials, even one the host configures, is refused naming the agent.
func TestSubmitRefusesAnUnmetRequest(t *testing.T) {
	for name, test := range map[string]struct {
		requested string
		want      string
	}{
		"unconfigured":          {"github-token", "invalid input: auth required: credential github-token is not in this host's configuration"},
		"another agent's":       {"model", "invalid input: requested credential model is not one of agent coder's credentials"},
		"no agent's credential": {"vault-token", "invalid input: requested credential vault-token is not one of agent coder's credentials"},
		"a pasted value":        {"ghp_NOT-A-REAL-TOKEN", "invalid input: a requested credential is not a valid credential name"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.host.credentials["vault-token"] = credential.Source{File: f.secret}
			f.addReceiver(t, "receiver-a", "pool-a").advertise(t, f.ctx, func(ad *wire.Advertisement) { ad.Offers = bothOffers() })
			_, err := f.host.Submit(f.ctx, coderTask(SubmitInput{Requested: []string{test.requested}}))
			if !errors.Is(err, ErrInvalidInput) || err.Error() != test.want {
				t.Fatalf("submit = %v; want %q", err, test.want)
			}
			if records, _ := readTasks(f.ctx, f.service.Operator, "pool-a"); len(records) != 0 {
				t.Fatal("published a task with an unmet request")
			}
		})
	}
}

// A replacement resolves the agent's current terms afresh, as a new submit would: every required credential, and every
// optional one the host resolves now, whether or not the original named it; a credential the terms removed is dropped,
// an optional one they added is supplied when the host has a source, and one they make required is required.
func TestAReplacementResolvesTheTermsAfresh(t *testing.T) {
	vault := operator.AgentCredential{TaskCredential: wire.TaskCredential{Name: "vault-token", Env: "VAULT_TOKEN"}, Required: new(bool)}
	for name, test := range map[string]struct {
		requested []string
		terms     func(*operator.AgentTerms)
		supplied  []string
	}{
		"requested":                            {[]string{"github-token"}, nil, []string{"openai", "github-token"}},
		"unnamed":                              {nil, nil, []string{"openai", "github-token"}},
		"an optional credential added":         {nil, func(agent *operator.AgentTerms) { agent.Credentials = append(agent.Credentials, vault) }, []string{"openai", "github-token", "vault-token"}},
		"a supplied credential removed":        {[]string{"github-token"}, func(agent *operator.AgentTerms) { agent.Credentials = agent.Credentials[:1] }, []string{"openai"}},
		"an optional credential made required": {nil, func(agent *operator.AgentTerms) { agent.Credentials[1].Required = nil }, []string{"openai", "github-token"}},
		"a required credential made optional":  {nil, func(agent *operator.AgentTerms) { agent.Credentials[0].Required = new(bool) }, []string{"openai", "github-token"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.host.credentials["github-token"] = credential.Source{File: f.secret}
			f.host.credentials["vault-token"] = credential.Source{File: f.secret}
			submitted, task := f.keyLostCodex(t, test.requested)
			if test.terms != nil {
				terms := testTerms()
				test.terms(&terms.Agents[1])
				if _, err := f.service.PoolApplied(f.ctx, "pool-a", terms, false); err != nil {
					t.Fatal(err)
				}
			}
			status, err := f.host.Status(f.ctx, submitted.RunID)
			if err != nil || status.Replacement == "" {
				t.Fatalf("status %+v, %v; want a replacement; logs:\n%s", status, err, f.logs.String())
			}
			replacement, values, err := open(t, f, status.Replacement, f.poolKeys["pool-a"])
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(replacement.Wherry.Supplied, test.supplied) || !slices.Equal(slices.Sorted(maps.Keys(values.Credentials)), slices.Sorted(slices.Values(test.supplied))) {
				t.Fatalf("replacement supplied %v and enveloped %v; want %v both, the original supplying %v", replacement.Wherry.Supplied,
					slices.Sorted(maps.Keys(values.Credentials)), test.supplied, task.submission.Wherry.Supplied)
			}
		})
	}
}

// keyLostCodex submits a coder task requesting requested and ends it key-lost after receiver-a claims it.
func (f *fixture) keyLostCodex(t *testing.T, requested []string) (SubmitResult, claimed) {
	t.Helper()
	receiver := f.addReceiver(t, "receiver-a", "pool-a")
	receiver.advertise(t, f.ctx, func(ad *wire.Advertisement) { ad.Offers = bothOffers() })
	submitted, err := f.host.Submit(f.ctx, coderTask(SubmitInput{Requested: requested}))
	if err != nil {
		t.Fatal(err)
	}
	task := receiver.claim(t, f.ctx, submitted.RunID)[0]
	receiver.feed(t, f.ctx, submitted.RunID, receiver.echo(t, task), receiver.status(t, task, 1, "claimed-1", "claimed", wire.TaskStateWorking, nil))
	receiver.keyLost(t, f.ctx, task)
	return submitted, task
}

// A replacement whose terms made a credential required that the host has no source for is refused auth required, the
// run left without a replacement, and a later pass resubmits it once the credential is configured.
func TestAReplacementWaitsForANewlyRequiredCredential(t *testing.T) {
	f := newFixture(t)
	submitted, _ := f.keyLostCodex(t, nil)
	terms := testTerms()
	terms.Agents[1].Credentials[1].Required = nil
	if _, err := f.service.PoolApplied(f.ctx, "pool-a", terms, false); err != nil {
		t.Fatal(err)
	}
	if status, err := f.host.Status(f.ctx, submitted.RunID); err != nil || status.Replacement != "" {
		t.Fatalf("status %+v, %v; want no replacement", status, err)
	}
	if logs := f.logs.String(); !strings.Contains(logs, "resubmit: invalid input: auth required: credential github-token is not in this host's configuration") {
		t.Fatalf("logs:\n%s\nwant the resubmission refused auth required", logs)
	}
	f.host.credentials["github-token"] = credential.Source{File: f.secret}
	status, err := f.host.Status(f.ctx, submitted.RunID)
	if err != nil || status.Replacement == "" {
		t.Fatalf("status %+v, %v; want a replacement once configured", status, err)
	}
	if replacement, _, err := open(t, f, status.Replacement, f.poolKeys["pool-a"]); err != nil || !slices.Equal(replacement.Wherry.Supplied, []string{"openai", "github-token"}) {
		t.Fatalf("replacement supplied %v, %v; want openai and github-token", replacement.Wherry.Supplied, err)
	}
}

func TestSubmitRefusesATaskCredentialOnAnAgentTarget(t *testing.T) {
	f := newFixture(t)
	f.addReceiver(t, "receiver-a", "pool-a").advertise(t, f.ctx, nil)
	_, err := f.host.Submit(f.ctx, SubmitInput{Selector: defaultSelector(), Prompt: "p", Credentials: []wire.TaskCredential{{Name: "openai", Env: "MODEL_API_KEY"}},
		EndBy: time.Now().Add(time.Minute), StartBy: time.Now().Add(time.Minute)})
	if !errors.Is(err, ErrInvalidInput) || !strings.Contains(err.Error(), "task credential openai takes the environment variable MODEL_API_KEY of one of agent claude's credentials") {
		t.Fatalf("submit = %v; want the collision named", err)
	}
	if records, _ := readTasks(f.ctx, f.service.Operator, "pool-a"); len(records) != 0 {
		t.Fatal("published a task whose credential takes the agent's target")
	}
}

func TestConfigSourcesAndGit(t *testing.T) {
	dir := t.TempDir()
	hostKey := filepath.Join(dir, "known_hosts")
	if err := os.WriteFile(hostKey, []byte("git.example.test ssh-ed25519 AAAA\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.yaml")
	for name, test := range map[string]struct{ config, want string }{
		"two kinds":                      {"credentials:\n  a: {file: x, env: A}\n", "config credential a: needs exactly one of file, env and command"},
		"no kind":                        {"credentials:\n  a: {}\n", "config credential a: needs exactly one of file, env and command"},
		"a literal":                      {"credentials:\n  a: value\n", "decode config"},
		"an empty command":               {"credentials:\n  a:\n    command: ['']\n", "config credential a: command names no program"},
		"a git url":                      {"git:\n  - url: 'git@github.com:'\n", "config git url git@github.com: must start with https:// or ssh://"},
		"a git url twice":                {"git:\n  - url: https://a/\n  - url: https://a/\n", "config git url https://a/ is listed twice"},
		"an unknown source":              {"git:\n  - url: https://a/\n    credential: absent\n", "names credential absent, which credentials does not configure"},
		"an unreadable key":              {"git:\n  - url: ssh://a/\n    host_key: " + filepath.Join(dir, "absent") + "\n", "config git url ssh://a/: host_key is not a readable file"},
		"a directory as key":             {"git:\n  - url: ssh://a/\n    host_key: " + dir + "\n", "config git url ssh://a/: host_key is not a readable file"},
		"storage without its secret key": {"credentials:\n  a: {env: A}\nstorage:\n  pool-a:\n    access_key: a\n", "config storage of pool pool-a requires access_key and secret_key"},
		"storage without its access key": {"credentials:\n  a: {env: A}\nstorage:\n  pool-a:\n    secret_key: a\n", "config storage of pool pool-a requires access_key and secret_key"},
		"one pair for every pool":        {"credentials:\n  a: {env: A}\nstorage:\n  access_key: a\n  secret_key: a\n", "decode config"},
		"an unknown access key": {"credentials:\n  a: {env: A}\nstorage:\n  pool-a:\n    access_key: absent\n    secret_key: a\n",
			"config storage of pool pool-a: access_key names credential absent, which credentials does not configure"},
		"an unknown secret key": {"credentials:\n  a: {env: A}\nstorage:\n  pool-a:\n    access_key: a\n    secret_key: absent\n",
			"config storage of pool pool-a: secret_key names credential absent, which credentials does not configure"},
		"storage key files": {"storage:\n  pool-a:\n    access_key_file: a\n    secret_key_file: b\n", "decode config"},
	} {
		if err := os.WriteFile(path, []byte("bundle: bundle.yaml\n"+test.config), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("config with %s: %v, want %q", name, err, test.want)
		}
	}
	config := "bundle: bundle.yaml\ncredentials:\n  a:\n    command: [vault, print, token]\n  s3: {env: S3}\ngit:\n  - url: ssh://a/\n    credential: a\n    host_key: " + hostKey +
		"\nstorage:\n  pool-a:\n    access_key: s3\n    secret_key: a\n"
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if config, err := LoadConfig(path); err != nil || !slices.Equal(config.Credentials["a"].Command, []string{"vault", "print", "token"}) || config.Git[0].HostKey != hostKey ||
		config.Storage["pool-a"] != (StorageConfig{AccessKey: "s3", SecretKey: "a"}) {
		t.Fatalf("config %+v, %v", config, err)
	}
}
