package view

import (
	"context"
	json "encoding/json/v2"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/signed"
	"github.com/benemon/wherry/internal/wire"
)

// taskTopicA is the signature task topic the fixture's claims name.
var taskTopicA = operator.SignatureTopic(poolA, agentA, map[string]string{"zone": "dc1"})

// submissionValue is host-a's signed submission of name's run with parts and S3 inputs.
func (f *fixture) submissionValue(name string, parts []wire.Part, s3 []wire.S3Input) []byte {
	f.t.Helper()
	run := runID(tenantA, hostA, name)
	submission := &wire.Submission{
		Message: wire.Message{MessageID: "message-" + name, ContextID: run, TaskID: run, Role: wire.RoleUser, Parts: parts, Extensions: []string{wire.ExtensionURI}},
		Wherry: wire.SubmissionBinding{Tenant: tenantA, Host: hostA, Pool: poolA, Run: run, RunNonce: nonce(name), Placement: wire.Placement{Agent: agentA, Selector: []wire.Requirement{}},
			TaskStartedBy: f.now.Add(time.Hour).Unix(), TaskEndedBy: f.now.Add(2 * time.Hour).Unix(), S3Inputs: s3},
	}
	return f.sign(submission, f.keys[signed.HostOwner(tenantA, hostA)])
}

// claimedTask writes value to the task topic as name's task, echoes the run bound to hash and claims it at the
// record's offset; it returns the run.
func (f *fixture) claimedTask(t0 time.Time, name string, value []byte, hash string) string {
	f.t.Helper()
	run := runID(tenantA, hostA, name)
	record := f.produce(taskTopicA, run, value, t0)
	f.echoWith(t0.Add(time.Second), receiverA, tenantA, hostA, poolA, name, hash)
	f.status(t0.Add(2*time.Second), st{receiver: receiverA, tenant: tenantA, pool: poolA, run: run, kind: "claimed", state: wire.TaskStateWorking, hash: hash, taskOffset: &record.Offset})
	return run
}

func task(t *testing.T, v *View, run string) Task {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	response, err := v.Task(ctx, run)
	if err != nil {
		t.Fatalf("task %s: %v", run, err)
	}
	return response
}

// The task is the record at the claimed offset, not the topic's first: another run's task precedes it. Its text parts
// are joined as the receiver joins them, and its raw, data and S3 inputs are listed by name and size, no bytes.
func TestTaskReadsTheClaimedRecord(t *testing.T) {
	f := newFixture(t)
	t0 := f.now.Add(-20 * time.Minute)
	earlier := f.submissionValue("earlier", []wire.Part{{Text: "the other run's prompt"}}, nil)
	f.claimedTask(t0, "earlier", earlier, wire.TaskHash(earlier))
	parts := []wire.Part{
		{Text: "Fix the build."},
		{Raw: wire.StdBytes("s3cr3t-raw-bytes"), Filename: "notes/plan.txt"},
		{Text: "Then run the tests."},
		{Data: []byte(`{"s3cr3t":"data"}`), Filename: "config"},
	}
	value := f.submissionValue("prompted", parts, []wire.S3Input{{Name: "data/big.bin", Size: 3 << 30, SHA256: hashOf("big")}})
	run := f.claimedTask(t0.Add(time.Minute), "prompted", value, wire.TaskHash(value))
	v := f.view(time.Hour, testCaps())
	got := task(t, v, run)
	want := Task{State: taskOK, Text: "Fix the build.\nThen run the tests.", Size: 34, Files: []TaskFile{{Name: "notes/plan.txt", Size: 16}, {Name: "config.json", Size: 17}, {Name: "data/big.bin", Size: 3 << 30}}}
	if got.State != want.State || got.Text != want.Text || got.Size != want.Size || got.Truncated || !slices.Equal(got.Files, want.Files) {
		t.Fatalf("task %+v; want %+v", got, want)
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "s3cr3t") || strings.Contains(string(encoded), "other run") {
		t.Errorf("the response carries an input's bytes or another task: %s", encoded)
	}
}

// A text over MaxLineText is cut at a rune boundary, its full size and the cut reported.
func TestTaskCutsTheTextAtARuneBoundary(t *testing.T) {
	f := newFixture(t)
	t0 := f.now.Add(-20 * time.Minute)
	// One byte then two-byte runes, so byte MaxLineText falls inside a rune.
	text := "a" + strings.Repeat("é", 20<<10)
	value := f.submissionValue("long", []wire.Part{{Text: text}}, nil)
	run := f.claimedTask(t0, "long", value, wire.TaskHash(value))
	v := f.view(time.Hour, testCaps())
	got := task(t, v, run)
	if got.State != taskOK || !got.Truncated || got.Size != int64(len(text)) || len(got.Text) != MaxLineText-1 || !utf8.ValidString(got.Text) || !strings.HasPrefix(text, got.Text) {
		t.Fatalf("state %s truncated %v size %d text %d bytes, valid %v", got.State, got.Truncated, got.Size, len(got.Text), utf8.ValidString(got.Text))
	}
}

// A run with no claim is not claimed; a claimed record below the log start, or on a task topic the configuration does
// not derive, is not retained.
func TestTaskStates(t *testing.T) {
	f := newFixture(t)
	t0 := f.now.Add(-20 * time.Minute)
	unclaimed := f.echo(t0, receiverA, tenantA, hostA, poolA, "unclaimed")
	value := f.submissionValue("expired", []wire.Part{{Text: "gone"}}, nil)
	expired := f.claimedTask(t0, "expired", value, wire.TaskHash(value))
	f.produce(taskTopicA, "", []byte("later"), t0.Add(3*time.Second))
	if err := f.cluster.DeleteRecords(taskTopicA, 0, 1); err != nil {
		t.Fatal(err)
	}
	elsewhere := runID(tenantA, hostA, "elsewhere")
	f.echo(t0, receiverA, tenantA, hostA, poolA, "elsewhere")
	status, key := f.statusValue(t0.Add(time.Second), st{receiver: receiverA, tenant: tenantA, pool: poolA, run: elsewhere, kind: "claimed", state: wire.TaskStateWorking})
	status.Wherry.TaskTopic = operator.SignatureTopic(poolA, "agent-z", nil)
	signedStatus := f.sign(status, key)
	f.produce(operator.PoolEventsTopic(poolA), elsewhere, signedStatus, t0.Add(time.Second))
	f.produce(operator.TenantTopic(tenantA), elsewhere, signedStatus, t0.Add(time.Second))
	v := f.view(time.Hour, testCaps())
	for run, want := range map[string]string{unclaimed: taskNotClaimed, expired: taskNotRetained, elsewhere: taskNotRetained} {
		if got := task(t, v, run); got.State != want || got.Text != "" || len(got.Files) != 0 {
			t.Errorf("%s: %+v; want %s", run, got, want)
		}
	}
	if _, err := v.Task(context.Background(), runID(tenantA, hostA, "never")); err != errNotFound {
		t.Errorf("an unknown run: %v", err)
	}
}

// A record whose SHA-256 is not the run's task hash, though it verifies, that hashes to it but does not parse, or that
// sits at the claimed offset under another run's key, is invalid and counted.
func TestTaskInvalid(t *testing.T) {
	f := newFixture(t)
	t0 := f.now.Add(-20 * time.Minute)
	value := f.submissionValue("swapped", []wire.Part{{Text: "s3cr3t-not-the-admitted-task"}}, nil)
	swapped := f.claimedTask(t0, "swapped", value, hashOf("the admitted task"))
	garbage := []byte("s3cr3t-not-a-record")
	unparsed := f.claimedTask(t0, "unparsed", garbage, wire.TaskHash(garbage))
	rekeyedValue := f.submissionValue("rekeyed", []wire.Part{{Text: "s3cr3t-under-another-key"}}, nil)
	rekeyed := runID(tenantA, hostA, "rekeyed")
	record := f.produce(taskTopicA, runID(tenantA, hostA, "other"), rekeyedValue, t0)
	f.echoWith(t0.Add(time.Second), receiverA, tenantA, hostA, poolA, "rekeyed", wire.TaskHash(rekeyedValue))
	f.status(t0.Add(2*time.Second), st{receiver: receiverA, tenant: tenantA, pool: poolA, run: rekeyed, kind: "claimed", state: wire.TaskStateWorking, hash: wire.TaskHash(rekeyedValue), taskOffset: &record.Offset})
	v := f.view(time.Hour, testCaps())
	for _, run := range []string{swapped, unparsed, rekeyed} {
		if got := task(t, v, run); got.State != taskInvalid || got.Text != "" || got.Size != 0 {
			t.Errorf("%s: %+v; want invalid", run, got)
		}
	}
	if counts := v.Snapshot(0).Counts; counts[countTaskInvalid] != 3 {
		t.Errorf("counts %v; want three invalid tasks", counts)
	}
}

// The route is behind the session cookie, answers a known run's state with 200 and logs as task.
func TestTaskRoute(t *testing.T) {
	f := newFixture(t)
	value := f.submissionValue("served", []wire.Part{{Text: "Serve the prompt."}}, nil)
	run := f.claimedTask(f.now.Add(-10*time.Minute), "served", value, wire.TaskHash(value))
	s := serveFixture(t, f, ServeOptions{})
	path := "/api/runs/" + run + "/task"
	if response, body := s.request(t, http.MethodGet, path, nil, nil, nil); response.StatusCode != http.StatusForbidden || body != textForbidden+"\n" {
		t.Fatalf("without a cookie: %d %q", response.StatusCode, body)
	}
	cookie := s.session(t)
	response, body := s.request(t, http.MethodGet, path, nil, cookie, nil)
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("GET task: %d %s", response.StatusCode, body)
	}
	var got Task
	if err := json.Unmarshal([]byte(body), &got); err != nil || got.State != taskOK || got.Text != "Serve the prompt." {
		t.Fatalf("GET task: %s %v", body, err)
	}
	if response, _ := s.request(t, http.MethodGet, "/api/runs/"+runID(tenantA, hostA, "never")+"/task", nil, cookie, nil); response.StatusCode != http.StatusNotFound {
		t.Errorf("an unknown run: %d", response.StatusCode)
	}
	for _, line := range []string{"view: GET task 403", "view: GET task 200", "view: GET task 404"} {
		if !strings.Contains(s.logs.String(), line+"\n") {
			t.Errorf("log %q lacks %q", s.logs.String(), line)
		}
	}
}
