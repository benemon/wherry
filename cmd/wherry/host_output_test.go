package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/wire"
)

// hostCommand runs a host command with args, printing to stdout.
type hostCommand func(args []string, stdout *bytes.Buffer) error

// hostJSON runs command with --format json and returns its decoded value, then without and returns its text.
func hostJSON(t *testing.T, command hostCommand, args ...string) (any, string) {
	t.Helper()
	var stdout bytes.Buffer
	if err := command(append(slices.Clone(args), "--format", "json"), &stdout); err != nil {
		t.Fatalf("%v --format json: %v", args, err)
	}
	var value any
	if err := json.Unmarshal(stdout.Bytes(), &value); err != nil {
		t.Fatalf("%v printed %q: %v", args, stdout.String(), err)
	}
	stdout.Reset()
	if err := command(args, &stdout); err != nil {
		t.Fatalf("%v: %v", args, err)
	}
	return value, stdout.String()
}

// cli adapts one of the host commands' functions to a hostCommand on b.
func cli(b *bus, run func(context.Context, *busclient.Host, []string, io.Writer, io.Writer) error) hostCommand {
	return func(args []string, stdout *bytes.Buffer) error {
		return run(b.ctx, b.client, args, stdout, io.Discard)
	}
}

// mcpValue calls the MCP tool name with arguments and returns its structured result decoded.
func mcpValue(t *testing.T, b *bus, name string, arguments map[string]any) any {
	t.Helper()
	var value any
	callTool(t, b.ctx, mcpSession(t, b.connect(t), nil), name, arguments, &value)
	return value
}

// withRun is value with runs replaced by RUN, so two submissions compare.
func withRun(value any, runs ...string) any {
	encoded, _ := json.Marshal(value)
	text := string(encoded)
	for _, run := range runs {
		text = strings.ReplaceAll(text, run, "RUN")
	}
	var replaced any
	json.Unmarshal([]byte(text), &replaced)
	return replaced
}

// Each host command's --format json value is its MCP tool's result on the same bus: receivers, submit, status of a run
// and of every run, events, cancel and result.
func TestHostFormatJSONIsTheMCPResult(t *testing.T) {
	t.Setenv("WHERRY_CONFIG", "")
	b := newBus(t)
	admitted := b.admitted(t)
	run := admitted.submission.Wherry.Run
	status := now(wire.TaskStateWorking)
	status.Message = &wire.Message{MessageID: "msg-working-1", Role: wire.RoleAgent, Parts: []wire.Part{{Text: workingLine}}, Extensions: []string{wire.ExtensionURI}}
	b.feed(t, run, b.status(t, admitted, "working-1", "working", status))
	finished := b.admitted(t)
	b.outputResult(t, finished, "report.md", "# Report\n", hashOf("# Report\n"))
	done := finished.submission.Wherry.Run

	for _, test := range []struct {
		name      string
		tool      string
		arguments map[string]any
		command   hostCommand
		args      []string
	}{
		{"receivers", "receivers", nil, cli(b, runReceivers), nil},
		{"status of a run", "status", map[string]any{"id": run}, cli(b, runStatus), []string{run}},
		{"status", "status", nil, cli(b, runStatus), nil},
		{"events", "events", map[string]any{"id": run}, cli(b, runEvents), []string{run}},
		{"result", "result", map[string]any{"id": done}, cli(b, runWait), []string{done}},
		{"cancel", "cancel", map[string]any{"id": run}, cli(b, runCancel), []string{run}},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := mcpValue(t, b, test.tool, test.arguments)
			got, _ := hostJSON(t, test.command, test.args...)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("--format json\n%v\nwant the MCP result\n%v", got, want)
			}
		})
	}
	t.Run("submit", func(t *testing.T) {
		want := mcpValue(t, b, "submit", map[string]any{"prompt": "work"})
		got, _ := hostJSON(t, cli(b, runSubmit), "--prompt", "work")
		if !reflect.DeepEqual(withRun(got, got.(map[string]any)["run"].(string)), withRun(want, want.(map[string]any)["run"].(string))) {
			t.Fatalf("--format json\n%v\nwant the MCP result\n%v", got, want)
		}
	})
}

// identities walks value and reports each key that names an identity other than as ruling 10 has it: id, receiver_id,
// and command outside a next or alt hint.
func identities(value any, parent string) []string {
	var found []string
	switch value := value.(type) {
	case map[string]any:
		for key, child := range value {
			if key == "id" || key == "receiver_id" || key == "command" && parent != "next" && parent != "alt" {
				found = append(found, key)
			}
			found = append(found, identities(child, key)...)
		}
	case []any:
		for _, child := range value {
			found = append(found, identities(child, parent)...)
		}
	}
	return found
}

// No host output names a run id, a receiver receiver_id, or its collect command command; the MCP tools' arguments keep
// id.
func TestHostOutputsNameEachIdentityOnce(t *testing.T) {
	t.Setenv("WHERRY_CONFIG", "")
	b, run := transcriptRun(t)
	session := mcpSession(t, b.connect(t), nil)
	for tool, arguments := range map[string]map[string]any{
		"receivers": nil, "status": {"id": run}, "events": {"id": run}, "logs": {"id": run}, "result": {"id": run},
		"submit": {"prompt": "work"}, "cancel": {"id": run},
	} {
		var value any
		callTool(t, b.ctx, session, tool, arguments, &value)
		if found := identities(value, ""); len(found) > 0 {
			t.Errorf("%s's result has %v; want run, receiver and next", tool, found)
		}
	}
	tools, err := session.ListTools(b.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range tools.Tools {
		encoded, _ := json.Marshal(tool.InputSchema)
		if want := tool.Name != "receivers" && tool.Name != "submit"; want != strings.Contains(string(encoded), `"id"`) {
			t.Errorf("%s's arguments %s; want id kept as the run's argument", tool.Name, encoded)
		}
	}
}

// facts are the values a text form shows: each action line's identity values and verb, result line values, Key/Value
// values, table cells, the reply's words; not the keys, headers, rules or a - for an empty cell.
func facts(text string) []string {
	var found []string
	block := ""
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		switch {
		case len(fields) == 0:
			block = ""
			continue
		case fields[0] == "Key" || fields[0] == "---":
			block = "keyvalue"
			continue
		case strings.ToUpper(line) == line && block == "":
			block = "table"
			continue
		case block == "keyvalue":
			fields = fields[1:]
		case strings.HasSuffix(fields[0], ":"):
			fields = fields[1:]
		}
		for _, field := range fields {
			if _, value, ok := strings.Cut(field, "="); ok {
				field = value
			}
			for _, value := range strings.Split(field, ",") {
				if value != "-" && value != "" {
					found = append(found, value)
				}
			}
		}
	}
	return found
}

// carries reports whether value holds fact in a string, as text prints it, or a number.
func carries(value any, fact string) bool {
	switch value := value.(type) {
	case string:
		return strings.Contains(value, fact) || strings.Contains(strings.ToLower(value), fact)
	case float64:
		return fmt.Sprint(value) == fact
	case map[string]any:
		for _, child := range value {
			if carries(child, fact) {
				return true
			}
		}
	case []any:
		for _, child := range value {
			if carries(child, fact) {
				return true
			}
		}
	}
	return false
}

// Every fact a host command prints in text is in its --format json value: status of a run, events, result, submit and
// cancel, whose verb is cancel and its action.
func TestHostTextPrintsNoFactItsJSONLacks(t *testing.T) {
	t.Setenv("WHERRY_CONFIG", "")
	b := newBus(t)
	admitted := b.admitted(t)
	run := admitted.submission.Wherry.Run
	status := now(wire.TaskStateWorking)
	status.Message = &wire.Message{MessageID: "msg-working-1", Role: wire.RoleAgent, Parts: []wire.Part{{Text: workingLine}}, Extensions: []string{wire.ExtensionURI}}
	b.feed(t, run, b.status(t, admitted, "working-1", "working", status))
	finished := b.admitted(t)
	b.outputResult(t, finished, "report.md", "# Report\n", hashOf("# Report\n"))
	for name, test := range map[string]struct {
		command hostCommand
		args    []string
	}{
		"status": {cli(b, runStatus), []string{run}},
		"events": {cli(b, runEvents), []string{run}},
		"result": {cli(b, runWait), []string{finished.submission.Wherry.Run}},
		"submit": {cli(b, runSubmit), []string{"--prompt", "work"}},
		"cancel": {cli(b, runCancel), []string{run}},
	} {
		value, text := hostJSON(t, test.command, test.args...)
		for _, fact := range facts(text) {
			// Submit's text and JSON are two submissions; its run differs by design.
			if name == "submit" && strings.HasPrefix(fact, "run-") || name == "cancel" && fact == "cancel" {
				continue
			}
			if !carries(value, fact) {
				t.Errorf("%s prints %q, which its JSON %v does not carry", name, fact, value)
			}
		}
	}
}

// actionLines counts text's action lines: unindented lines of key=value pairs then one verb.
func actionLines(text string) int {
	count := 0
	for _, line := range strings.Split(text, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || strings.HasPrefix(line, " ") || !strings.Contains(fields[0], "=") {
			continue
		}
		count++
	}
	return count
}

// Each mutating host command prints one action line on success: submit, cancel and rotate --key; host init's two,
// the key's and the request's, are its own test's.
func TestHostMutationsPrintOneActionLine(t *testing.T) {
	t.Setenv("WHERRY_CONFIG", "")
	b := newBus(t)
	run := b.admitted(t).submission.Wherry.Run
	for name, command := range map[string]func(*bytes.Buffer, *bytes.Buffer) error{
		"submit": func(out, err *bytes.Buffer) error {
			return runSubmit(b.ctx, b.client, []string{"--prompt", "work"}, out, err)
		},
		"cancel": func(out, err *bytes.Buffer) error { return runCancel(b.ctx, b.client, []string{run}, out, err) },
	} {
		var stdout, stderr bytes.Buffer
		if err := command(&stdout, &stderr); err != nil {
			t.Fatal(err)
		}
		if count := actionLines(stdout.String()); count != 1 {
			t.Errorf("%s printed %q: %d action lines; want 1", name, stdout.String(), count)
		}
	}
	var stdout bytes.Buffer
	if err := writeAction(&stdout, []pair{{"key_id", "k2"}}, "rotated", []pair{{"old_key_id", "k1"}}, nil, nil); err != nil || actionLines(stdout.String()) != 1 {
		t.Fatalf("rotate --key's action %q", stdout.String())
	}
}

// Task states print as the A2A enum lower-cased in text and as the enum in JSON; GATED prints the wire's token.
func TestHostTextPrintsWireValues(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := writeRuns(&stdout, &stderr, statusOutput{Runs: []runOutput{{ID: "run-a", Pool: "pool-a", State: string(wire.TaskStateInputRequired)}}}); err != nil {
		t.Fatal(err)
	}
	if row := tableRow(stdout.String(), "run-a"); len(row) != 4 || row[3] != "task_state_input_required" {
		t.Fatalf("status printed %q; want task_state_input_required", stdout.String())
	}
	stdout.Reset()
	gates := []string{wire.GatedSuspended, wire.GatedNoReadyOffer, wire.GatedPendingRun, wire.GatedDraining}
	var output receiversOutput
	for i, gate := range gates {
		output.Receivers = append(output.Receivers, busclient.Receiver{ReceiverID: fmt.Sprintf("r%d", i), Pool: "pool-a", Status: "live", LastAdvertised: time.Now(), Gated: gate})
	}
	if err := writeReceivers(&stdout, &stderr, output); err != nil {
		t.Fatal(err)
	}
	for i, gate := range gates {
		if row := tableRow(stdout.String(), fmt.Sprintf("r%d", i)); len(row) != 9 || row[8] != gate {
			t.Errorf("receivers printed %q; want GATED %s for r%d", stdout.String(), gate, i)
		}
	}
}
