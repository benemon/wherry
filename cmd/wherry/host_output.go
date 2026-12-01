package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/wire"
)

// The host commands' values are the MCP tools' results, built here for both, so --format json prints what the tool
// returns.

func receiversOf(receivers []busclient.Receiver) receiversOutput {
	return receiversOutput{Receivers: append([]busclient.Receiver{}, receivers...)}
}

func submitted(result busclient.SubmitResult, skipped int, waitCommand func(id string) string) submitOutput {
	return submitOutput{ID: result.RunID, Pool: result.Pool, Action: "submitted", Next: []hint{{Command: waitCommand(result.RunID)}},
		Unsupplied: result.Unsupplied, Skipped: skipped}
}

func runOf(result busclient.StatusResult) runOutput {
	return runOutput{
		ID: result.RunID, Pool: result.Pool, State: string(result.Status.State), Model: result.Model, Message: cmp.Or(statusText(result.Status), notes(result.Unclaimed, result.Waiting, result.CancelRequested)),
		Updated: result.Updated.UTC().Format(time.RFC3339Nano), Redacted: result.Redacted, ReplacedBy: result.Replacement,
	}
}

func statusOf(runs busclient.RunsResult) statusOutput {
	output := statusOutput{Runs: []runOutput{}, Skipped: runs.Skipped}
	for _, result := range runs.Runs {
		output.Runs = append(output.Runs, runOf(result))
	}
	return output
}

func cancelOf(result busclient.CancelResult) cancelOutput {
	return cancelOutput{ID: result.RunID, Action: "requested", Skipped: result.Skipped}
}

func eventsOf(id string, result busclient.EventsResult) eventsOutput {
	output := eventsOutput{ID: id, Events: []eventOutput{}, Chunks: []chunksOutput{}, Redacted: result.Redacted, Skipped: result.Skipped}
	for _, record := range result.Statuses {
		status := record.StatusUpdate.Status
		output.Events = append(output.Events, eventOutput{
			Attempt: record.Wherry.Attempt, Kind: record.Wherry.Kind, State: string(status.State),
			Receiver: record.Wherry.Receiver, Time: status.Timestamp, Message: statusText(status),
		})
	}
	for attempt, chunks := range result.Chunks {
		output.Chunks = append(output.Chunks, chunksOutput{Attempt: attempt, Chunks: chunks})
	}
	sort.Slice(output.Chunks, func(i, j int) bool {
		return output.Chunks[i].Attempt < output.Chunks[j].Attempt
	})
	return output
}

// pendingReply is result's reply for a run unfinished at the wait's end, from its last status.
func pendingReply(id string, status busclient.StatusResult) waitReply {
	return waitReply{
		ID: id, State: string(status.Status.State), Model: status.Model, Message: cmp.Or(statusText(status.Status), notes(status.Unclaimed, status.Waiting, status.CancelRequested)),
		Redacted: status.Redacted, Skipped: status.Skipped,
	}
}

// awaitedReply is result's reply for a finished run and what Collect made of it; the reply file is the caller's.
func awaitedReply(id string, result busclient.AwaitResult, collected busclient.Collected) waitReply {
	output := waitReply{
		ID: id, State: string(result.Status.State), Model: result.Model, Message: cmp.Or(statusText(result.Status), notes(result.Unclaimed, result.CancelRequested)),
		Redacted: result.Redacted, Skipped: result.Skipped,
	}
	if len(result.Runs) > 1 {
		output.Runs = result.Runs
	}
	if result.Task != nil {
		for _, artifact := range result.Task.Artifacts {
			output.Artifacts = append(output.Artifacts, resultArtifact{ArtifactID: artifact.ArtifactID, Parts: resultParts(artifact.Parts)})
		}
	}
	for _, written := range collected.Outputs {
		output.Outputs = append(output.Outputs, outputReply{Name: written.Name, Path: written.Path, SHA256: written.SHA256, Size: written.Size})
	}
	output.NotReturned = append(result.NotReturned, collected.Rejected...)
	output.FetchedRef, output.NotFetched = collected.Fetched, collected.NotFetched
	return output
}

// textState is a task state as text prints it: the A2A enum lower-cased.
func textState(state string) string {
	return strings.ToLower(state)
}

// cell is a value in one table cell: its newlines and tabs as spaces, so a row stays one line of columns.
func cell(value string) string {
	return strings.NewReplacer("\n", " ", "\t", " ").Replace(value)
}

func writeReceivers(stdout, stderr io.Writer, output receiversOutput) error {
	var rows [][]string
	for _, receiver := range output.Receivers {
		age := ""
		if !receiver.LastAdvertised.IsZero() {
			age = max(time.Since(receiver.LastAdvertised), 0).Round(time.Second).String()
		}
		ready := 0
		var agents []string
		for _, profile := range receiver.Profiles {
			if profile.Ready {
				ready++
			}
			if !slices.Contains(agents, profile.Agent) {
				agents = append(agents, profile.Agent)
			}
		}
		rows = append(rows, []string{receiver.ReceiverID, receiver.Pool, receiver.Status, strconv.FormatInt(receiver.InFlight, 10),
			strconv.FormatInt(receiver.Capacity, 10), fmt.Sprintf("%d/%d", ready, len(receiver.Profiles)), age, cellList(agents), receiver.Gated})
	}
	return writeTable(stdout, stderr, "receivers", []string{"receiver", "pool", "status", "in_flight", "capacity", "ready", "age", "agents", "gated"}, rows)
}

// writeSubmitted prints submit's action line, and on stderr the hidden entries its directory inputs skipped and the
// optional credentials the run goes without.
func writeSubmitted(stdout, stderr io.Writer, output submitOutput, hidden []string) error {
	if err := writeAction(stdout, []pair{{"run", output.ID}}, output.Action, []pair{{"pool", output.Pool}}, nil, nil); err != nil {
		return err
	}
	for _, line := range hidden {
		writeWarning(stderr, line, nil, nil)
	}
	if len(output.Unsupplied) > 0 {
		writeWarning(stderr, "unsupplied credentials: "+cellList(output.Unsupplied), nil, nil)
	}
	return nil
}

func writeRuns(stdout, stderr io.Writer, output statusOutput) error {
	var rows [][]string
	for _, run := range output.Runs {
		rows = append(rows, []string{run.ID, run.Pool, run.Model, textState(run.State)})
	}
	if err := writeTable(stdout, stderr, "runs", []string{"run", "pool", "model", "state"}, rows); err != nil {
		return err
	}
	warnSkipped(stderr, output.Skipped)
	return nil
}

// writeRun prints one run's status as Key/Value: waiting, unclaimed and cancel while no receiver has reported a status,
// the message, which can run over lines, last.
func writeRun(stdout, stderr io.Writer, result busclient.StatusResult) error {
	run := runOf(result)
	rows := []pair{{"run", run.ID}, {"state", textState(run.State)}, {"pool", run.Pool}}
	if run.Model != "" {
		rows = append(rows, pair{"model", run.Model})
	}
	rows = append(rows, pair{"updated", run.Updated})
	if result.Waiting != "" {
		rows = append(rows, pair{"waiting", result.Waiting})
	}
	if result.Unclaimed != "" {
		rows = append(rows, pair{"unclaimed", result.Unclaimed})
	}
	if result.CancelRequested != "" {
		rows = append(rows, pair{"cancel", strings.TrimPrefix(result.CancelRequested, "cancel ")})
	}
	if run.ReplacedBy != "" {
		rows = append(rows, pair{"replaced_by", run.ReplacedBy})
	}
	if text := statusText(result.Status); text != "" {
		rows = append(rows, pair{"message", text})
	}
	if err := writeKeyValue(stdout, rows); err != nil {
		return err
	}
	warnRedacted(stderr, run.Redacted)
	warnSkipped(stderr, result.Skipped)
	return nil
}

func writeEvents(stdout, stderr io.Writer, output eventsOutput) error {
	var rows [][]string
	for _, event := range output.Events {
		rows = append(rows, []string{strconv.FormatInt(event.Attempt, 10), event.Kind, textState(event.State), event.Receiver, event.Time, cell(event.Message)})
	}
	if err := writeTable(stdout, stderr, "events", []string{"attempt", "kind", "state", "receiver", "time", "message"}, rows); err != nil {
		return err
	}
	if len(output.Chunks) > 0 {
		rows = nil
		for _, chunks := range output.Chunks {
			rows = append(rows, []string{strconv.FormatInt(chunks.Attempt, 10), strconv.Itoa(chunks.Chunks)})
		}
		if len(output.Events) > 0 {
			fmt.Fprintln(stdout)
		}
		if err := writeTable(stdout, stderr, "chunks", []string{"attempt", "chunks"}, rows); err != nil {
			return err
		}
	}
	warnRedacted(stderr, output.Redacted)
	warnSkipped(stderr, output.Skipped)
	return nil
}

// writeReply prints result's reply: Key/Value of the run, or with notes pending, of why it waits, its outputs with the git command for each git output and
// not_fetched under them, then the reply text, last, so a caller that keeps only the tail of the output still sees it;
// its notes go to stderr.
func writeReply(stdout, stderr io.Writer, reply waitReply, notes waitNotes) error {
	rows := []pair{{"run", reply.ID}, {"state", textState(reply.State)}}
	if reply.Model != "" {
		rows = append(rows, pair{"model", reply.Model})
	}
	if notes.waiting != "" {
		rows = append(rows, pair{"waiting", notes.waiting})
	}
	if notes.cancel != "" {
		rows = append(rows, pair{"cancel", strings.TrimPrefix(notes.cancel, "cancel ")})
	}
	if err := writeKeyValue(stdout, rows); err != nil {
		return err
	}
	if notes.pending {
		warnRedacted(stderr, reply.Redacted)
		warnSkipped(stderr, reply.Skipped)
		return nil
	}
	if len(reply.Outputs) > 0 {
		var outputs [][]string
		var next []hint
		var results []pair
		for _, output := range reply.Outputs {
			outputs = append(outputs, []string{output.Name, output.Path, strconv.FormatInt(output.Size, 10)})
			switch output.Name {
			case wire.GitPatch:
				next = append(next, hint{Command: "git am " + output.Path})
			case wire.GitBundle:
				if reply.FetchedRef != "" {
					next = append(next, hint{Command: "git merge " + reply.FetchedRef})
					continue
				}
				if reply.NotFetched != "" {
					results = append(results, pair{"not_fetched", reply.NotFetched})
				}
				next = append(next, hint{Command: "git fetch " + output.Path + " HEAD"})
			}
		}
		fmt.Fprintln(stdout)
		if err := writeTable(stdout, stderr, "outputs", []string{"output", "path", "size"}, outputs); err != nil {
			return err
		}
		var b strings.Builder
		for _, result := range results {
			b.WriteString("  " + result.key + ": " + result.value + "\n")
		}
		writeHints(&b, next, nil)
		if _, err := io.WriteString(stdout, b.String()); err != nil {
			return err
		}
	}
	if reply.Message != "" {
		if _, err := fmt.Fprintf(stdout, "\n%s\n", reply.Message); err != nil {
			return err
		}
	}
	for i := 1; i < len(reply.Runs); i++ {
		writeWarning(stderr, reply.Runs[i-1]+" resubmitted as "+reply.Runs[i], nil, nil)
	}
	for _, output := range reply.NotReturned {
		writeWarning(stderr, "output "+output.Name+" not returned: "+output.Reason, nil, nil)
	}
	switch {
	case reply.Reply == nil:
	case reply.Reply.Rejected != "":
		writeWarning(stderr, "reply rejected by this host: "+reply.Reply.Rejected+"; printed its preview", nil, nil)
	case reply.Reply.Cut:
		writeWarning(stderr, "reply cut at the pool's limit", nil, nil)
	}
	warnRedacted(stderr, reply.Redacted)
	warnSkipped(stderr, reply.Skipped)
	return nil
}

func warnRedacted(stderr io.Writer, counts map[string]int) {
	for _, name := range slices.Sorted(maps.Keys(counts)) {
		writeWarning(stderr, fmt.Sprintf("%s redacted %d times", name, counts[name]), nil, nil)
	}
}

func warnSkipped(stderr io.Writer, count int) {
	if count > 0 {
		writeWarning(stderr, fmt.Sprintf("skipped %d unverifiable records", count), nil, nil)
	}
}

// formatFlag registers --format, which -F names too once shortened.
func formatFlag(flags *flag.FlagSet) *string {
	return flags.String("format", "", "print the result as json or yaml")
}

// inFormat is err as it prints under format, json or yaml, once the flags parsed.
func inFormat(err error, format string) error {
	if err != nil && format != "" {
		return formatErr{err, format}
	}
	return err
}

// keyRotated is what host rotate --key prints.
type keyRotated struct {
	KeyID    string `json:"key_id"`
	OldKeyID string `json:"old_key_id"`
	Action   string `json:"action"`
}

// requestSent is what host rotate --scram prints: the request's state once the rotation ran.
type requestSent struct {
	Request string `json:"request"`
	Action  string `json:"action"`
	Resent  bool   `json:"resent"`
}

func hostRotate(args []string, stdout, stderr io.Writer) (err error) {
	const rotateUsage = "usage: wherry host rotate --key|--scram [--format json|yaml] [--config-file <file>]"
	flags := flag.NewFlagSet("host rotate", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	key := flags.Bool("key", false, "replace the host's signing key")
	scram := flags.Bool("scram", false, "request a new SCRAM credential")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *key == *scram {
		return errors.New(rotateUsage)
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	config, err := loadConfig(*configFile)
	if err != nil {
		return err
	}
	if *scram {
		logger := log.New(stderr, "", 0)
		host, err := busclient.Connect(config, logger)
		if err != nil {
			return err
		}
		defer host.Close()
		// The rotation's last request state is its result; one before it, a pending approval, prints as connecting's do.
		var events []busclient.SCRAMEvent
		if err := host.RotateSCRAM(context.Background(), func(event busclient.SCRAMEvent) { events = append(events, event) }); err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		for _, event := range events[:len(events)-1] {
			logger.Print(event)
		}
		last := events[len(events)-1]
		sent := requestSent{Request: last.Request, Action: last.Action, Resent: last.Resent}
		return render(stdout, *format, sent, func(w io.Writer) error {
			_, err := fmt.Fprintln(w, last)
			return err
		})
	}
	old, next, err := busclient.RotateKey(context.Background(), config)
	if err != nil {
		return err
	}
	rotated := keyRotated{KeyID: next, OldKeyID: old, Action: "rotated"}
	return render(stdout, *format, rotated, func(w io.Writer) error {
		return writeAction(w, []pair{{"key_id", next}}, rotated.Action, []pair{{"old_key_id", old}}, nil, nil)
	})
}
