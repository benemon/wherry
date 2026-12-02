package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/benemon/wherry/internal/operator"
)

// decoded is value as --format json prints it, decoded.
func decoded(t *testing.T, value any) map[string]any {
	t.Helper()
	var encoded bytes.Buffer
	if err := renderJSON(&encoded, value); err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(encoded.Bytes(), &object); err != nil {
		t.Fatal(err)
	}
	return object
}

// carries reports whether value holds fact: in a string, as text prints it, or as a number or bool.
func carries(value any, fact string) bool {
	switch value := value.(type) {
	case string:
		return strings.Contains(value, fact) || strings.Contains(strings.ToLower(value), fact)
	case map[string]any:
		for _, child := range value {
			if carries(child, fact) {
				return true
			}
		}
		return false
	case []any:
		for _, child := range value {
			if carries(child, fact) {
				return true
			}
		}
		return false
	case nil:
		return false
	}
	return fmt.Sprint(value) == fact
}

// missingFacts is each fact text prints that value, a --format json result decoded, does not carry: each action line's
// identity values and verb, result line values, Key/Value values and table cells, split at commas, words of the fixed
// vocabulary aside; not keys, headers, rules or a - for an empty cell. A Warning: or Error: line's facts are its
// key=value pairs and numbers, the rest its fixed words; hint lines are commands built from the facts.
func missingFacts(text string, value any) []string {
	var missing []string
	// check: ok is the ok field.
	vocabulary := []string{"(on", "the", "host)", "(dry", "run)", "ok"}
	block := ""
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		note := strings.HasPrefix(line, "Warning: ") || strings.HasPrefix(line, "Error: ")
		switch {
		case len(fields) == 0:
			block = ""
			continue
		case fields[0] == "next:" || fields[0] == "alt:":
			continue
		case fields[0] == "Key" || fields[0] == "---":
			block = "keyvalue"
			continue
		case strings.ToUpper(line) == line && block == "":
			block = "table"
			continue
		case block == "keyvalue":
			fields = fields[1:]
		}
		for _, field := range fields {
			_, after, pair := strings.Cut(field, "=")
			if pair {
				field = after
			}
			field = strings.TrimSuffix(field, ";")
			if note && !pair && strings.Trim(field, "0123456789") != "" {
				continue
			}
			if strings.HasSuffix(field, ":") || slices.Contains(vocabulary, field) {
				continue
			}
			for _, token := range strings.Split(field, ",") {
				if token != "" && token != "-" && !carries(value, token) && !carries(value, strings.Trim(token, "\"")) {
					missing = append(missing, token)
				}
			}
		}
	}
	return missing
}

// Each operator shape prints its text form, carries in JSON every fact the text prints, and gives its fields the types
// and omissions of the field table.
func TestOperatorShapes(t *testing.T) {
	type shape struct {
		name   string
		value  any
		text   func(stdout, stderr *bytes.Buffer) error
		stdout string
		stderr string
		fields map[string]any
	}
	approved := requestsApproved{Requests: []requestApproved{
		requestApprovedOf(operator.RequestOutcome{Request: "3f9c", Tenant: "ben", Host: "work", Action: "approved"}),
		requestApprovedOf(operator.RequestOutcome{Request: "77aa", Tenant: "ben", Host: "old", Action: "expired"}),
		requestApprovedOf(operator.RequestOutcome{Request: "9e8f", Tenant: "ben", Host: "mbp", Err: errors.New("timed out"), Open: true}),
	}}
	report := checkedOf([]operator.CredentialProblem{{Tenant: "ben", Host: "old", Credential: "none"}, {Tenant: "ben", Host: "work", Credential: "enrolment"}},
		[]operator.Leftover{{Topic: "wherry.host.ben.old", Tenant: "ben", Host: "old", Offsets: 2}, {Topic: "wherry.receiver.r9", Receiver: "r9", Kept: true}})
	listed := requestsListedOf(operator.RequestList{Requests: []operator.ListedRequest{{Request: "3f9c", Tenant: "ben", Host: "work", Kind: "scram-sha-512", State: "pending"}}, BadSignatures: 3})
	receiver := receiverApplied{Receiver: "r1", Action: "configured", Bundle: "bundles/receivers/r1.bundle", Restart: true, Doc: docsSite + "install-receiver-nomad",
		LocalConfig: "receivers/r1.config.yaml", LocalConfigState: "present"}
	revoked := hostBundled{Tenant: "ben", Host: "work", Bundle: "bundles/hosts/ben/work.bundle", Action: "revoked", Next: []hint{hostInitHint("bundles/hosts/ben/work.bundle")},
		Warnings: []string{"a session opened with the old password can last up to 800ms more"}}
	refreshed := hostBundled{Tenant: "ben", Host: "work", Bundle: "bundles/hosts/ben/work.bundle", Action: "unchanged"}
	recorded := storageRecorded{Tenant: "ben", Storage: "storage/ben.yaml", Action: "recorded", Next: []hint{{Command: "wherry operator rotate --tenant ben --host mbp --storage"}}}
	initialised := operatorInitialised{Principal: operator.OperatorPrincipal, PasswordFile: "operator.password", Action: "configured"}
	removed := principalRemoved{Tenant: "ben", Host: "work", Action: "removed", Steps: []removalStep{{Step: 5, Name: "waited", Complete: true, Until: "2026-12-01T16:20:00Z"}, {Step: 6, Name: "membership ended", Complete: true}}}
	for _, test := range []shape{
		{"approve", approved, func(stdout, stderr *bytes.Buffer) error { return writeRequestsApproved(stdout, stderr, approved) },
			"request=3f9c tenant=ben host=work approved\nrequest=77aa tenant=ben host=old expired\n",
			"Error: request=9e8f still approving error=\"timed out\"\n  next: wherry operator approve 9e8f\n  alt: wherry operator revoke --tenant ben --host mbp\n",
			map[string]any{"requests": []any{
				map[string]any{"request": "3f9c", "tenant": "ben", "host": "work", "action": "approved"},
				map[string]any{"request": "77aa", "tenant": "ben", "host": "old", "action": "expired"},
				map[string]any{"request": "9e8f", "tenant": "ben", "host": "mbp", "error": "request=9e8f still approving error=\"timed out\"",
					"next": []any{map[string]any{"command": "wherry operator approve 9e8f"}}, "alt": []any{map[string]any{"command": "wherry operator revoke --tenant ben --host mbp"}}},
			}}},
		{"check", report, func(stdout, stderr *bytes.Buffer) error { return writeChecked(stdout, stderr, report) },
			"TOPIC                TENANT  HOST  RECEIVER  POOL  OFFSETS  HOLDS KEYS\nwherry.host.ben.old  ben     old   -         -     2        false\nwherry.receiver.r9   -       -     r9        -     0        true\n",
			"Warning: tenant=ben host=old has no credential ID\n  next: wherry operator revoke --tenant ben --host old\nWarning: tenant=ben host=work is on its enrolment password\n  next: wherry operator list requests\n",
			map[string]any{"ok": false, "credentials": []any{map[string]any{"tenant": "ben", "host": "old", "credential": "none"}, map[string]any{"tenant": "ben", "host": "work", "credential": "enrolment"}},
				"leftovers": []any{map[string]any{"topic": "wherry.host.ben.old", "tenant": "ben", "host": "old", "offsets": float64(2), "holds_keys": false},
					map[string]any{"topic": "wherry.receiver.r9", "receiver": "r9", "offsets": float64(0), "holds_keys": true}}}},
		{"check ok", checkedOf(nil, nil), func(stdout, stderr *bytes.Buffer) error { return writeChecked(stdout, stderr, checkedOf(nil, nil)) },
			"check: ok\n", "", map[string]any{"ok": true, "credentials": []any{}, "leftovers": []any{}}},
		{"list requests", listed, func(stdout, stderr *bytes.Buffer) error { return writeRequestsListed(stdout, stderr, listed) },
			"REQUEST  TENANT  HOST  KIND           STATE\n3f9c     ben     work  scram-sha-512  pending\n", "Warning: 3 requests have a bad signature\n",
			map[string]any{"requests": []any{map[string]any{"request": "3f9c", "tenant": "ben", "host": "work", "kind": "scram-sha-512", "state": "pending"}}, "bad_signature": float64(3), "credentials": []any{}}},
		{"apply --receiver", receiver, func(stdout, stderr *bytes.Buffer) error { return writeReceiverApplied(stdout, receiver) },
			"receiver=r1 configured\n  bundle: bundles/receivers/r1.bundle\n  restart: true\n  doc: https://benemon.github.io/wherry/install-receiver-nomad\n  local_config: receivers/r1.config.yaml\n  local_config_state: present\n", "",
			map[string]any{"receiver": "r1", "action": "configured", "bundle": "bundles/receivers/r1.bundle", "restart": true, "doc": "https://benemon.github.io/wherry/install-receiver-nomad",
				"local_config": "receivers/r1.config.yaml", "local_config_state": "present"}},
		{"receiver unchanged", receiverApplied{Receiver: "r1", Action: "unchanged", Doc: docsSite + "install"},
			func(stdout, stderr *bytes.Buffer) error {
				return writeReceiverApplied(stdout, receiverApplied{Receiver: "r1", Action: "unchanged", Doc: docsSite + "install"})
			},
			"receiver=r1 unchanged\n", "", map[string]any{"receiver": "r1", "action": "unchanged", "restart": false, "doc": "https://benemon.github.io/wherry/install"}},
		{"revoke", revoked, func(stdout, stderr *bytes.Buffer) error { return writeHostBundled(stdout, stderr, revoked) },
			"tenant=ben host=work revoked\n  bundle: bundles/hosts/ben/work.bundle\n  next: wherry host init work.bundle (on the host)\n",
			"Warning: a session opened with the old password can last up to 800ms more\n",
			map[string]any{"tenant": "ben", "host": "work", "bundle": "bundles/hosts/ben/work.bundle", "action": "revoked", "next": []any{map[string]any{"command": "wherry host init work.bundle", "where": "host"}},
				"warnings": []any{"a session opened with the old password can last up to 800ms more"}}},
		{"rotate --storage unchanged", refreshed, func(stdout, stderr *bytes.Buffer) error { return writeHostBundled(stdout, stderr, refreshed) },
			"tenant=ben host=work unchanged\n  bundle: bundles/hosts/ben/work.bundle\n", "",
			map[string]any{"tenant": "ben", "host": "work", "bundle": "bundles/hosts/ben/work.bundle", "action": "unchanged"}},
		{"storage", recorded, func(stdout, stderr *bytes.Buffer) error {
			return writeAction(stdout, []pair{{"tenant", "ben"}}, recorded.Action, []pair{{"storage", recorded.Storage}}, recorded.Next)
		}, "tenant=ben recorded\n  storage: storage/ben.yaml\n  next: wherry operator rotate --tenant ben --host mbp --storage\n", "",
			map[string]any{"tenant": "ben", "storage": "storage/ben.yaml", "action": "recorded", "next": []any{map[string]any{"command": "wherry operator rotate --tenant ben --host mbp --storage"}}}},
		{"init", initialised, func(stdout, stderr *bytes.Buffer) error {
			return writeAction(stdout, []pair{{"principal", initialised.Principal}}, initialised.Action, []pair{{"password_file", initialised.PasswordFile}}, nil)
		}, "principal=wherry.operator configured\n  password_file: operator.password\n", "",
			map[string]any{"principal": "wherry.operator", "password_file": "operator.password", "action": "configured"}},
		{"remove --host", removed, func(stdout, stderr *bytes.Buffer) error {
			return writeAction(stdout, []pair{{"tenant", "ben"}, {"host", "work"}}, removed.Action, nil, nil)
		}, "tenant=ben host=work removed\n", "",
			map[string]any{"tenant": "ben", "host": "work", "action": "removed", "steps": []any{
				map[string]any{"step": float64(5), "name": "waited", "complete": true, "until": "2026-12-01T16:20:00Z"},
				map[string]any{"step": float64(6), "name": "membership ended", "complete": true}}}},
	} {
		var stdout, stderr bytes.Buffer
		if err := test.text(&stdout, &stderr); err != nil {
			t.Fatal(err)
		}
		if stdout.String() != test.stdout || stderr.String() != test.stderr {
			t.Errorf("%s printed\n%s\nstderr\n%s\nwant\n%s\nstderr\n%s", test.name, stdout.String(), stderr.String(), test.stdout, test.stderr)
		}
		object := decoded(t, test.value)
		if got, _ := json.Marshal(object); !bytes.Equal(got, must(json.Marshal(test.fields))) {
			t.Errorf("%s -F json = %s; want %s", test.name, got, must(json.Marshal(test.fields)))
		}
		if missing := missingFacts(stdout.String()+stderr.String(), object); len(missing) > 0 {
			t.Errorf("%s prints %q, which its JSON does not carry", test.name, missing)
		}
	}
}

func must(encoded []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return encoded
}

// The fact check fails a text form printing what its JSON does not carry.
func TestTextFactsCatchesAFactMissingFromJSON(t *testing.T) {
	if missing := missingFacts("tenant=ben created\n  bundle: x.bundle\n", decoded(t, tenantChanged{Tenant: "ben", Action: "created"})); !slices.Equal(missing, []string{"x.bundle"}) {
		t.Fatalf("a bundle line JSON lacks: missing %q; want x.bundle", missing)
	}
}

// A remove whose step 5 starts prints its wait's end, and the steps that complete, on stderr; step 5's completion is its
// start's line.
func TestRemovalProgress(t *testing.T) {
	var stderr bytes.Buffer
	until := time.Date(2026, 12, 1, 16, 20, 0, 0, time.UTC)
	progress := removalProgress(&stderr, new(time.Time))
	for _, step := range []operator.RevocationStep{
		{Number: 1, Name: operator.RevocationSteps[1], Complete: true}, {Number: 2, Name: operator.RevocationSteps[2], Complete: true},
		{Number: 3, Name: operator.RevocationSteps[3], Complete: true}, {Number: 4, Name: operator.RevocationSteps[4], Complete: true},
		{Number: 5, Until: until}, {Number: 5, Name: operator.RevocationSteps[5], Complete: true},
		{Number: 6, Name: operator.RevocationSteps[6], Complete: true},
	} {
		progress(step)
	}
	want := "[1/6] revocation recorded, password rotated\n[2/6] grants removed\n[3/6] brokers probed\n[4/6] credential deleted\n[5/6] waiting until 2026-12-01T16:20:00Z\n[6/6] membership ended\n"
	if stderr.String() != want {
		t.Fatalf("progress\n%s\nwant\n%s", stderr.String(), want)
	}
}

// apply --receiver's doc: line names the plugin type's install guide when every profile names that one type, else the
// install overview; each page it names is a page of the docs.
func TestReceiverDocIsADocsPage(t *testing.T) {
	config := func(kinds ...string) operator.ReceiverConfig {
		var c operator.ReceiverConfig
		for _, kind := range kinds {
			c.Profiles = append(c.Profiles, operator.ProfileSettings{Plugin: kind})
		}
		return c
	}
	for _, test := range []struct {
		config operator.ReceiverConfig
		want   string
	}{
		{config("nomad", "nomad"), "install-receiver-nomad"},
		{config("kubernetes"), "install-receiver-kubernetes"},
		{config("systemd"), "install-receiver-systemd"},
		{config("nomad", "systemd"), "install"},
		{config("fake"), "install"},
	} {
		if got := receiverDoc(test.config); got != docsSite+test.want {
			t.Errorf("receiverDoc(%v) = %s; want %s", test.config.Profiles, got, docsSite+test.want)
		}
	}
	for _, page := range append(slices.Clone(receiverInstallPages), "") {
		name := "install.md"
		if page != "" {
			name = "install-receiver-" + page + ".md"
		}
		if _, err := os.Stat(filepath.Join("..", "..", "docs", name)); err != nil {
			t.Errorf("doc: names %s, which the docs lack: %v", name, err)
		}
	}
}

// Waiting for operator.lock is one Warning: line naming the holder, with how to go first only for a revoke or remove.
func TestLockWaitWarning(t *testing.T) {
	var out strings.Builder
	warn := func(holder *operatorLockHolder) {
		fact, next := lockWaitWarning(holder)
		writeWarning(&out, fact, next)
	}
	warn(&operatorLockHolder{Command: "wherry operator approve", Verb: "approve", PID: 12, Host: "mbp"})
	warn(&operatorLockHolder{Command: "wherry operator revoke --tenant ben --host work", Verb: "revoke", PID: 12, Host: "mbp"})
	warn(nil)
	want := `Warning: operator.lock held by "wherry operator approve" (pid 12 on mbp) interrupt=unsafe
Warning: operator.lock held by "wherry operator revoke --tenant ben --host work" (pid 12 on mbp) interrupt=safe
  next: kill -INT 12 (on the mbp)
  next: wherry operator revoke --tenant ben --host work
Warning: operator.lock held by another operator command
`
	if out.String() != want {
		t.Errorf("printed\n%s\nwant\n%s", out.String(), want)
	}
}
