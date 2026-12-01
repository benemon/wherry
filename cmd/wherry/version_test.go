package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// version prints its version=, revision= lines as text, and the same facts under --format with modified always present.
func TestVersionFormat(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var text bytes.Buffer
	if err := run([]string{"version"}, &text, &text); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"version", "--format", "json"}, {"version", "-F", "json"}} {
		var stdout, stderr bytes.Buffer
		if err := run(args, &stdout, &stderr); err != nil {
			t.Fatalf("%v: %v (stderr %q)", args, err, stderr.String())
		}
		var object map[string]any
		if err := json.Unmarshal(stdout.Bytes(), &object); err != nil {
			t.Fatalf("%v printed %q: %v", args, stdout.String(), err)
		}
		version, _ := object["version"].(string)
		revision, isString := object["revision"].(string)
		modified, isBool := object["modified"].(bool)
		if len(object) != 3 || !isString || !isBool {
			t.Fatalf("%v = %v; want version, revision and modified, each typed", args, object)
		}
		want := "version=" + version + "\nrevision=" + revision + "\n"
		if modified {
			want += "modified=true\n"
		}
		if text.String() != want {
			t.Errorf("text %q; want the JSON's facts %q", text.String(), want)
		}
	}
	var yaml bytes.Buffer
	if err := run([]string{"version", "-F", "yaml"}, &yaml, &yaml); err != nil || !strings.HasPrefix(yaml.String(), "version: ") || !strings.Contains(yaml.String(), "\nmodified: ") {
		t.Errorf("version -F yaml = %q, %v; want the same fields as YAML", yaml.String(), err)
	}
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"version", "extra"}, "usage: wherry version [--format json|yaml]"},
		{[]string{"version", "--format", "xml"}, "--format takes json or yaml"},
	} {
		var stdout bytes.Buffer
		if err := run(test.args, &stdout, &stdout); err == nil || err.Error() != test.want || stdout.Len() != 0 {
			t.Errorf("%v = %v, %q; want %q", test.args, err, stdout.String(), test.want)
		}
	}
	if code := runMain([]string{"version", "-F", "xml"}, &bytes.Buffer{}, &bytes.Buffer{}); code != 2 {
		t.Errorf("version -F xml exits %d; want 2", code)
	}
}

// receiver rotate --key prints the new key as its action line with the old key under it, or the same as JSON or YAML.
func TestReceiverRotateKeyOutput(t *testing.T) {
	for _, test := range []struct {
		format, want string
	}{
		{"", "key_id=k2 rotated\n  old_key_id: k1\n"},
		{"json", "{\n  \"key_id\": \"k2\",\n  \"old_key_id\": \"k1\",\n  \"action\": \"rotated\"\n}\n"},
		{"yaml", "key_id: k2\nold_key_id: k1\naction: rotated\n"},
	} {
		var stdout bytes.Buffer
		if err := writeKeyRotated(&stdout, test.format, "k1", "k2"); err != nil || stdout.String() != test.want {
			t.Errorf("format %q = %q, %v; want %q", test.format, stdout.String(), err, test.want)
		}
	}
}

// receiver rotate takes -F and refuses another format before it reads any configuration; receiver run takes none.
func TestReceiverRotateFormatFlag(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var stderr bytes.Buffer
	if code := runMain([]string{"receiver", "rotate", "--key", "-F", "xml"}, &bytes.Buffer{}, &stderr); code != 2 || stderr.String() != "wherry: --format takes json or yaml\n" && stderr.String() != "Error: --format takes json or yaml\n" {
		t.Errorf("receiver rotate -F xml = %d, %q; want 2 and the usage error", code, stderr.String())
	}
	stderr.Reset()
	// The bundle the default configuration names is absent, so rotate fails after its flags parsed: an error object.
	code := runMain([]string{"receiver", "rotate", "--key", "-c", t.TempDir() + "/absent.yaml", "-F", "json"}, &bytes.Buffer{}, &stderr)
	var object map[string]any
	if err := json.Unmarshal(stderr.Bytes(), &object); code != 1 || err != nil || object["error"] == nil {
		t.Errorf("receiver rotate -F json failing = %d, %q; want 1 and the error object", code, stderr.String())
	}
	if err := run([]string{"receiver", "run", "--format", "json"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil || err.Error() != "flag provided but not defined: -format" {
		t.Errorf("receiver run --format = %v; want it undefined", err)
	}
}
