package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// An action line is the identity's key=value pairs and the verb, then its result lines and hints indented two spaces.
func TestWriteAction(t *testing.T) {
	var out bytes.Buffer
	next := []hint{{Command: "wherry host init work.bundle", Where: "host"}}
	if err := writeAction(&out, []pair{{"tenant", "ben"}, {"host", "work"}}, "created", []pair{{"bundle", "bundles/hosts/ben/work.bundle"}}, next); err != nil {
		t.Fatal(err)
	}
	want := "tenant=ben host=work created\n" +
		"  bundle: bundles/hosts/ben/work.bundle\n" +
		"  next: wherry host init work.bundle (on the host)\n"
	if out.String() != want {
		t.Fatalf("action = %q; want %q", out.String(), want)
	}
}

// A table is uppercase headers over aligned rows two spaces apart, an empty cell as -; with no rows it prints nothing on
// stdout and No <kinds> on stderr.
func TestWriteTable(t *testing.T) {
	var stdout, stderr bytes.Buffer
	rows := [][]string{{"ben", "acme-agents", cellList([]string{"mbp", "work"})}, {"carol", "", ""}}
	if err := writeTable(&stdout, &stderr, "tenants", []string{"tenant", "pools", "hosts"}, rows); err != nil {
		t.Fatal(err)
	}
	want := "TENANT  POOLS        HOSTS\n" +
		"ben     acme-agents  mbp,work\n" +
		"carol   -            -\n"
	if stdout.String() != want || stderr.Len() != 0 {
		t.Fatalf("table = %q, stderr %q; want %q", stdout.String(), stderr.String(), want)
	}
	stdout.Reset()
	if err := writeTable(&stdout, &stderr, "tenants", []string{"tenant"}, nil); err != nil {
		t.Fatal(err)
	}
	if stdout.Len() != 0 || stderr.String() != "No tenants\n" {
		t.Fatalf("empty table = %q, stderr %q; want nothing and No tenants", stdout.String(), stderr.String())
	}
}

// Key/Value prints its headers and rule, and a multi-line value as the last row.
func TestWriteKeyValue(t *testing.T) {
	var out bytes.Buffer
	if err := writeKeyValue(&out, []pair{{"run", "run-a"}, {"state", "task_state_working"}, {"message", "line one\nline two"}}); err != nil {
		t.Fatal(err)
	}
	want := "Key      Value\n" +
		"---      -----\n" +
		"run      run-a\n" +
		"state    task_state_working\n" +
		"message  line one\n" +
		"line two\n"
	if out.String() != want {
		t.Fatalf("key/value = %q; want %q", out.String(), want)
	}
}

// A warning and an error in text are one line each with their hints under them.
func TestWriteWarningAndError(t *testing.T) {
	var out bytes.Buffer
	next := []hint{{Command: "wherry operator approve r1"}}
	if err := writeWarning(&out, "no custodian yet", next); err != nil {
		t.Fatal(err)
	}
	want := "Warning: no custodian yet\n  next: wherry operator approve r1\n"
	if out.String() != want {
		t.Fatalf("warning = %q; want %q", out.String(), want)
	}
	out.Reset()
	err := formatErr{&hintedError{errors.New("request=r1 still approving"), next}, ""}
	if err := writeError(&out, "", err); err != nil {
		t.Fatal(err)
	}
	if want := "Error: request=r1 still approving\n  next: wherry operator approve r1\n"; out.String() != want {
		t.Fatalf("error = %q; want %q", out.String(), want)
	}
}

// renderedValue is a fixed value with the strings YAML 1.1 would read as something else, a whole float and hints.
type renderedValue struct {
	Name     string            `json:"name"`
	Strings  map[string]string `json:"strings"`
	Size     int64             `json:"size"`
	Ratio    float64           `json:"ratio"`
	DryRun   bool              `json:"dry_run"`
	Optional string            `json:"optional,omitempty"`
	Next     []hint            `json:"next"`
	HTML     string            `json:"html"`
}

var rendered = renderedValue{
	Name: "ben",
	Strings: map[string]string{
		"no": "no", "on": "on", "null": "null", "exp": "1e6", "yes": "Yes", "tilde": "~", "date": "2026-12-01", "hex": "0x1f",
		"sexagesimal": "1:20", "inf": ".inf", "int": "42", "float": "4.5", "true": "true", "empty": "", "plain": "acme-agents",
	},
	Size:  1000000,
	Ratio: 1e6,
	Next:  []hint{{Command: "wherry host init work.bundle", Where: "host"}, {Command: "wherry operator check"}},
	HTML:  "a<b&c",
}

// JSON is indented two spaces, unescaped, with no omitted field but those tagged omitempty.
func TestRenderJSON(t *testing.T) {
	var out bytes.Buffer
	if err := renderJSON(&out, struct {
		Size  int64   `json:"size"`
		Ratio float64 `json:"ratio"`
		HTML  string  `json:"html"`
		Next  []hint  `json:"next"`
	}{rendered.Size, rendered.Ratio, rendered.HTML, rendered.Next}); err != nil {
		t.Fatal(err)
	}
	want := `{
  "size": 1000000,
  "ratio": 1000000,
  "html": "a<b&c",
  "next": [
    {
      "command": "wherry host init work.bundle",
      "where": "host"
    },
    {
      "command": "wherry operator check"
    }
  ]
}
`
	if out.String() != want {
		t.Fatalf("json = %s; want %s", out.String(), want)
	}
}

// yaml.v3 alone, given the document's strings in plain style, quotes only what YAML 1.2 reads as another type, so it
// leaves plain the forms Ansible's YAML 1.1 loader reads as a bool or a sexagesimal int, or cannot construct; were it to
// quote them, renderYAML's own quoting could go.
func TestYAMLV3LeavesYAML11ScalarsPlain(t *testing.T) {
	var document yaml.Node
	if err := yaml.Unmarshal([]byte(`["yes", "Yes", "on", "off", "no", "1:30", "<<", "="]`), &document); err != nil {
		t.Fatal(err)
	}
	for _, node := range document.Content[0].Content {
		node.Style = 0
	}
	document.Content[0].Style = 0
	var out bytes.Buffer
	if err := yaml.NewEncoder(&out).Encode(&document); err != nil {
		t.Fatal(err)
	}
	if want := "- yes\n- Yes\n- on\n- off\n- no\n- 1:30\n- <<\n- =\n"; out.String() != want {
		t.Errorf("yaml.v3 encoded\n%s\nwant\n%s", out.String(), want)
	}
}

// YAML is block style indented 4, each string plain unless YAML 1.1 would read it as another type, then double-quoted;
// a whole float prints whole, and the document decodes to the JSON's values.
func TestRenderYAML(t *testing.T) {
	var out bytes.Buffer
	if err := renderYAML(&out, rendered); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	for _, line := range []string{
		"name: ben\n", "size: 1000000\n", "ratio: 1000000\n", "dry_run: false\n", "html: a<b&c\n",
		"    plain: acme-agents\n", "    int: \"42\"\n", "    float: \"4.5\"\n", "    exp: \"1e6\"\n", "    \"no\": \"no\"\n",
		"    \"on\": \"on\"\n", "    \"null\": \"null\"\n", "    \"yes\": \"Yes\"\n", "    tilde: \"~\"\n", "    date: \"2026-12-01\"\n",
		"    hex: \"0x1f\"\n", "    sexagesimal: \"1:20\"\n", "    inf: \".inf\"\n", "    \"true\": \"true\"\n", "    empty: \"\"\n",
		"next:\n    - command: wherry host init work.bundle\n      where: host\n    - command: wherry operator check\n",
	} {
		if !strings.Contains(text, line) {
			t.Errorf("yaml lacks %q:\n%s", line, text)
		}
	}
	if strings.ContainsAny(text, "{}[]") || strings.Contains(text, "e+06") {
		t.Errorf("yaml has flow style or an exponent:\n%s", text)
	}
	var fromYAML, fromJSON any
	if err := yaml.Unmarshal(out.Bytes(), &fromYAML); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(rendered)
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(encoded, &fromJSON); err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(fromYAML)
	b, _ := json.Marshal(fromJSON)
	if !bytes.Equal(a, b) {
		t.Errorf("yaml decodes to %s; want %s", a, b)
	}
}

// A command that fails after its flags parsed prints its error as an object on stderr in the format asked for, nothing
// on stdout, and keeps its exit code; a --format other than json or yaml is a usage error with status 2.
func TestFormatErrors(t *testing.T) {
	dir := t.TempDir()
	for _, format := range []string{"json", "yaml"} {
		var stdout, stderr bytes.Buffer
		code := runMain([]string{"operator", "add", "--tenant", "ben", "--host", "work", "-d", filepath.Join(dir, "absent"), "-F", format}, &stdout, &stderr)
		var object errorObject
		var decodeErr error
		if format == "json" {
			decodeErr = json.Unmarshal(stderr.Bytes(), &object)
		} else {
			decodeErr = yaml.Unmarshal(stderr.Bytes(), &object)
		}
		if code != 1 || stdout.Len() != 0 || decodeErr != nil || !strings.Contains(object.Error, "absent") {
			t.Errorf("-F %s on a failing command = %d, stdout %q, stderr %q (%v); want 1 and the error object on stderr", format, code, stdout.String(), stderr.String(), decodeErr)
		}
	}
	var stdout, stderr bytes.Buffer
	if code := runMain([]string{"operator", "add", "--tenant", "ben", "--format", "xml"}, &stdout, &stderr); code != 2 || stderr.String() != "Error: --format takes json or yaml\n" {
		t.Errorf("--format xml = %d, %q; want 2 and the usage error", code, stderr.String())
	}
	if code := exitCode(formatErr{&exitError{timeoutCode, errors.New("late")}, "json"}); code != timeoutCode {
		t.Errorf("exit code under --format = %d; want %d", code, timeoutCode)
	}
	stderr.Reset()
	err := formatErr{&hintedError{errors.New("tenant=ben host=work exists"), []hint{{Command: "wherry operator revoke --tenant ben --host work"}}}, "json"}
	if err := writeError(&stderr, "json", err); err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(stderr.Bytes(), &object); err != nil {
		t.Fatal(err)
	}
	if len(object) != 2 || object["error"] != "tenant=ben host=work exists" || len(object["next"].([]any)) != 1 {
		t.Errorf("error object = %v; want error and next", object)
	}
}

// -d and -F are --dir and --format to the operator's form check; -F is no flag of the commands that take no --format.
func TestFormatFlagPlumbing(t *testing.T) {
	_, options, err := operatorArgs([]string{"add", "--tenant", "ben", "--host", "work", "-d", "ops", "-F", "yaml"})
	if err != nil || options["dir"] != "ops" || options["format"] != "yaml" {
		t.Fatalf("operator -d -F = %v, %v; want dir ops and format yaml", options, err)
	}
	if _, _, err := operatorArgs([]string{"view", "-F", "json"}); err == nil || err.Error() != "unknown option --format" {
		t.Errorf("operator view -F = %v; want it refused", err)
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("WHERRY_CONFIG", "")
	for _, args := range [][]string{{"host", "mcp"}, {"host", "logs", "run-a"}, {"logs", "run-a"}, {"receiver", "run"}, {"dev", "up"}} {
		if err := run(append(args, "-F", "json"), io.Discard, io.Discard); err == nil || err.Error() != "flag provided but not defined: -F" {
			t.Errorf("wherry %s -F json = %v; want -F undefined", strings.Join(args, " "), err)
		}
	}
}

// add --tenant --host prints its action line, bundle and the host init to run on the host, or the same as JSON or YAML;
// an existing host is an error naming revoke, as an object on stderr under --format.
func TestHostAddOutput(t *testing.T) {
	service := operatorEnv(t)
	if err := service.TenantAdd(t.Context(), "ben"); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		host, format, want string
	}{
		{"work", "", "tenant=ben host=work created\n  bundle: bundles/hosts/ben/work.bundle\n  next: wherry host init work.bundle (on the host)\n"},
		{"mbp", "json", `{
  "tenant": "ben",
  "host": "mbp",
  "action": "created",
  "bundle": "bundles/hosts/ben/mbp.bundle",
  "next": [
    {
      "command": "wherry host init mbp.bundle",
      "where": "host"
    }
  ]
}
`},
		{"desk", "yaml", "tenant: ben\nhost: desk\naction: created\nbundle: bundles/hosts/ben/desk.bundle\nnext:\n    - command: wherry host init desk.bundle\n      where: host\n"},
	} {
		args := []string{"operator", "add", "--tenant", "ben", "--host", test.host}
		if test.format != "" {
			args = append(args, "--format", test.format)
		}
		var stdout, stderr bytes.Buffer
		if code := runMain(args, &stdout, &stderr); code != 0 || stdout.String() != test.want || stderr.Len() != 0 {
			t.Errorf("add --host %s -F %q = %d, %q, stderr %q; want %q", test.host, test.format, code, stdout.String(), stderr.String(), test.want)
		}
	}
	if err := os.Remove(filepath.Join("bundles", "hosts", "ben", "work.bundle")); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"operator", "add", "--tenant", "ben", "--host", "work", "-F", "json"}, &stdout, &stderr)
	var object errorObject
	if err := json.Unmarshal(stderr.Bytes(), &object); err != nil {
		t.Fatalf("stderr %q: %v", stderr.String(), err)
	}
	want := errorObject{Error: "tenant=ben host=work exists", Next: []hint{{Command: "wherry operator revoke --tenant ben --host work"}}}
	if code != 1 || stdout.Len() != 0 || object.Error != want.Error || len(object.Next) != 1 || object.Next[0] != want.Next[0] {
		t.Errorf("add of an existing host -F json = %d, stdout %q, stderr %q; want 1 and %+v", code, stdout.String(), stderr.String(), want)
	}
	stderr.Reset()
	if code := runMain([]string{"operator", "add", "--tenant", "ben", "--host", "work"}, &stdout, &stderr); code != 1 || stderr.String() != "Error: tenant=ben host=work exists\n  next: wherry operator revoke --tenant ben --host work\n" {
		t.Errorf("add of an existing host = %d, %q; want the error and its next line", code, stderr.String())
	}
}
