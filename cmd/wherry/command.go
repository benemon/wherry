package main

import (
	"cmp"
	"context"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	busclient "github.com/benemon/wherry/internal/client"
	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/wire"
)

// usage is what wherry --help prints: every command under its role's word.
const usage = `usage: wherry <command>

operator:
  wherry operator init|check|view
  wherry operator list|show|apply|add|remove|allow|deny|suspend|resume|rotate|storage
  wherry operator approve|reject|revoke
receiver:
  wherry receiver run|rotate
host:
  wherry host init|rotate|receivers|mcp
  wherry host submit|result|status|events|logs|cancel
shortcuts for wherry host submit|result|status|events|logs|cancel:
  wherry submit|result|status|events|logs|cancel
developer:
  wherry dev init|up|down [--reset]
wherry version
`

// dayToDay are the host's day-to-day commands, which wherry also runs without the host word.
var dayToDay = map[string]func(context.Context, *busclient.Host, []string, io.Writer, io.Writer) error{
	"submit": runSubmit, "cancel": runCancel, "result": runWait, "status": runStatus, "events": runEvents, "logs": runLogs,
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "-h", "--help":
		fmt.Fprint(stdout, usage)
		return nil
	case "receiver":
		return runReceiver(args[1:], stdout, stderr)
	case "operator":
		return runOperator(args[1:], stdout, stderr)
	case "host":
		return runHost(args[1:], stdout, stderr)
	case "dev":
		return runDev(args[1:], stdout, stderr)
	case "version":
		return runVersion(args[1:], stdout, stderr)
	}
	if command, ok := dayToDay[args[0]]; ok {
		return command(context.Background(), nil, args[1:], stdout, stderr)
	}
	return fmt.Errorf("unknown command %q", args[0])
}

func runHost(args []string, stdout, stderr io.Writer) error {
	const hostUsage = "usage: wherry host <init|rotate|receivers|mcp|submit|result|status|events|logs|cancel>"
	if len(args) == 0 {
		return errors.New(hostUsage)
	}
	switch args[0] {
	case "-h", "-help", "--help":
		fmt.Fprintln(stderr, hostUsage)
		return flag.ErrHelp
	case "init":
		const initUsage = "usage: wherry host init [<bundle>] [--config-file <file>] [--ca-cert <pem>|@<file>|@-] [--format json|yaml]"
		flags := flag.NewFlagSet("host init", flag.ContinueOnError)
		flags.SetOutput(stderr)
		configFile := flags.String("config-file", "", "host configuration file")
		caCert := flags.String("ca-cert", "", "PEM of a CA the host's Kafka and S3 connections trust beside the machine's trust store, written as ca_cert: the text, @<file> or @-")
		format := formatFlag(flags)
		shorten(flags, "F", "c")
		positional, err := parseAnywhere(flags, args[1:])
		if err != nil {
			return err
		}
		if len(positional) > 1 {
			return errors.New(initUsage)
		}
		if err := checkFormat(*format); err != nil {
			return err
		}
		path, err := configPath(*configFile)
		if err != nil {
			return err
		}
		var ca *string
		if wasSet(flags, "ca-cert") {
			text, _, err := caCertFlag(*caCert)
			if err != nil {
				return err
			}
			ca = &text
		}
		return inFormat(hostInit(context.Background(), path, strings.Join(positional, ""), ca, *format, stdout, stderr), *format)
	case "rotate":
		return hostRotate(args[1:], stdout, stderr)
	case "mcp":
		return runMCP(context.Background(), args[1:], stderr)
	case "receivers":
		return runReceivers(context.Background(), nil, args[1:], stdout, stderr)
	}
	if command, ok := dayToDay[args[0]]; ok {
		return command(context.Background(), nil, args[1:], stdout, stderr)
	}
	return fmt.Errorf("unknown host command %q", args[0])
}

// parseAnywhere parses flags given before, between or after the positional arguments, which it returns in order, those
// before a flag error with it.
func parseAnywhere(flags *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for {
		if err := flags.Parse(args); err != nil {
			return positional, err
		}
		if flags.NArg() == 0 {
			return positional, nil
		}
		positional, args = append(positional, flags.Arg(0)), flags.Args()[1:]
	}
}

// configPath is the host config a host command reads: flag's, else $WHERRY_CONFIG, else the default.
func configPath(flag string) (string, error) {
	if path := cmp.Or(flag, os.Getenv("WHERRY_CONFIG")); path != "" {
		return path, nil
	}
	return busclient.DefaultConfigPath()
}

func loadConfig(flag string) (busclient.Config, error) {
	path, err := configPath(flag)
	if err != nil {
		return busclient.Config{}, err
	}
	return busclient.LoadConfig(path)
}

func commandClient(client *busclient.Host, configFile string, stderr io.Writer) (*busclient.Host, func(), error) {
	if client != nil {
		return client, func() {}, nil
	}
	config, err := loadConfig(configFile)
	if err != nil {
		return nil, nil, err
	}
	client, err = busclient.Connect(config, log.New(stderr, "", 0))
	if err != nil {
		return nil, nil, err
	}
	return client, client.Close, nil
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
		return writeAction(w, []pair{{"key_id", next}}, rotated.Action, []pair{{"old_key_id", old}}, nil)
	})
}

func runReceivers(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("receivers", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: wherry host receivers [--format json|yaml] [--config-file <file>]")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	receivers, err := client.Receivers(ctx)
	if err != nil {
		return err
	}
	output := receiversOf(receivers)
	return render(stdout, *format, output, func(w io.Writer) error { return writeReceivers(w, stderr, output) })
}

func runCancel(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("cancel", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New("usage: wherry host cancel <run-id> [--format json|yaml] [--config-file <file>]")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	result, err := client.Cancel(ctx, positional[0])
	if err != nil {
		return err
	}
	output := cancelOf(result)
	if err := render(stdout, *format, output, func(w io.Writer) error {
		return writeAction(w, []pair{{"run", output.ID}}, "cancel "+output.Action, nil, nil)
	}); err != nil {
		return err
	}
	warnSkipped(stderr, output.Skipped)
	return nil
}

func runSubmit(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("submit", flag.ContinueOnError)
	flags.SetOutput(stderr)
	wait := flags.Bool("wait", false, "collect the result after submitting")
	outputsDir := flags.String("outputs-dir", "", "directory for the run's outputs (requires --wait)")
	configFile := flags.String("config-file", "", "host configuration file")
	agent := flags.String("agent", "", "agent to run (default: the pool's default agent)")
	model := flags.String("model", "", "model the agent runs, one of its models as receivers lists them (default: the agent's default model)")
	selectorText := flags.String("selector", "", "labels the profile must carry: key=v|v, key!=v|v, key, !key, comma-separated")
	prompt := flags.String("prompt", "", "the prompt: its text, @<file> for a file's contents or @- for standard input")
	gitRemote := flags.String("git", "", "<remote>[@<ref>] or .: git repository the agent clones, an https or ssh URL or user@host:path, at a branch, tag or commit, or without @<ref> at its default branch's commit; . is this repository's origin at the current commit, which must be on it")
	gitPath := flags.String("git-path", "", "checkout directory, relative (default: the repository name)")
	gitChanges := flags.String("git-changes", "", "bundle, patch or none: the agent's commits come back as changes.bundle (default), as changes.patch, or not at all")
	continueRun := flags.String("continue", "", "<run-id>: continue a run of this host with its context: from the changes.bundle result collected for a run with --git, in its repository, returning the next one through the pool's bucket, or with the outputs result collected for any other run as the inputs previous/<name>")
	var inputs []string
	flags.Func("input", "<file>|<dir>: a file to deliver to the agent's input directory, or a directory whose files it gets under the directory's name, hidden entries skipped (repeatable)", func(value string) error {
		if strings.HasSuffix(value, ":s3") {
			return errors.New("inputs move to S3 by size; drop :s3")
		}
		inputs = append(inputs, value)
		return nil
	})
	var credentials []wire.TaskCredential
	var requested []string
	flags.Func("credential", "<name>, <name>:file=<file> or <name>:env=<variable>: require the agent's optional credential <name>, failing without a value for it, or deliver configured credential <name> as file <file> in the agent's credentials directory or in its environment variable <variable> (repeatable)", func(value string) error {
		name, target, targeted := strings.Cut(value, ":")
		kind, at, _ := strings.Cut(target, "=")
		switch {
		case !targeted:
			requested = append(requested, name)
		case kind == "file" && at != "":
			credentials = append(credentials, wire.TaskCredential{Name: name, File: at})
		case kind == "env" && at != "":
			credentials = append(credentials, wire.TaskCredential{Name: name, Env: at})
		default:
			return errors.New("want <name>, <name>:file=<file> or <name>:env=<variable>")
		}
		return nil
	})
	var outputs []wire.ExpectedOutput
	flags.Func("output", "<name>: a file the agent must leave in its output directory; one over the pool's output limit returns through the pool's bucket (repeatable)", outputFlag(&outputs))
	startBy := flags.String("start-by", busclient.DefaultStartBy.String(), "task_started_by: an RFC 3339 time or a Go duration from now by which the agent's job starts")
	endBy := flags.String("end-by", busclient.DefaultEndBy.String(), "task_ended_by: an RFC 3339 time or a Go duration from now by which the task ends")
	format := formatFlag(flags)
	shorten(flags, "F", "a", "c", "l", "m", "p", "w")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("usage: wherry host submit [--agent <name>] [--model <name>] [--selector <requirements>] --prompt <text>|@<file>|@- [--git <remote>[@<ref>]|. [--git-path <path>] [--git-changes bundle|patch|none] | --continue <run-id>] [--input <file>|<dir>]... [--credential <name>|<name>:file=<file>|<name>:env=<variable>]... [--output <name>]... [--start-by <time>|<duration>] [--end-by <time>|<duration>] [--wait [--outputs-dir <dir>]] [--format json|yaml] [--config-file <file>]")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	if wasSet(flags, "outputs-dir") && !*wait {
		return errors.New("--outputs-dir requires --wait")
	}
	// Names are checked before any file is opened past its stat: the host opens them once it has.
	var files []busclient.InputFile
	// hidden is the line for each --input DIR that skipped hidden entries, printed once the run is submitted.
	var hidden []string
	skippedHidden := 0
	for _, path := range inputs {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			// A FIFO is refused on this stat, before an open that would wait for a writer.
			if !info.Mode().IsRegular() {
				return fmt.Errorf("--input %s: not a regular file", path)
			}
			files = append(files, busclient.InputFile{Name: filepath.Base(path), Open: func() (io.ReadSeekCloser, error) {
				file, err := os.Open(path)
				if err != nil {
					return nil, err
				}
				// The file opened is the file the stat saw, as a walked directory's files are.
				if opened, err := file.Stat(); err != nil || !os.SameFile(info, opened) {
					file.Close()
					return nil, errors.New("not the file submit checked")
				}
				return file, nil
			}})
			continue
		}
		base, err := busclient.DirBase(path)
		if err != nil {
			return fmt.Errorf("--input %s: %w", path, err)
		}
		root, err := os.OpenRoot(path)
		if err != nil {
			return err
		}
		defer root.Close()
		walked, skipped, err := busclient.DirInputs(root, base, nil)
		if err != nil {
			return fmt.Errorf("--input %s: %w", path, err)
		}
		files = append(files, walked...)
		if skipped > 0 {
			hidden = append(hidden, fmt.Sprintf("%d hidden entries under %s skipped", skipped, path))
			skippedHidden += skipped
		}
	}
	var git *wire.GitInput
	if *continueRun != "" && (wasSet(flags, "git") || wasSet(flags, "git-path") || wasSet(flags, "git-changes")) {
		return errors.New("--continue takes the git input of the run it continues: drop --git, --git-path and --git-changes")
	}
	if *gitRemote != "" {
		remote, ref := busclient.ParseGit(*gitRemote)
		if ref == "" && remote != *gitRemote {
			return errors.New("--git REMOTE@ needs a branch, tag or commit after @; drop the @ for the default branch")
		}
		git = &wire.GitInput{Remote: remote, Ref: ref, Path: *gitPath}
	} else if wasSet(flags, "git-path") || wasSet(flags, "git-changes") {
		return errors.New("--git-path and --git-changes need --git")
	}
	if !wasSet(flags, "prompt") {
		return errors.New("submit requires --prompt")
	}
	now := time.Now()
	startTime, err := busclient.ParseBound(*startBy, now)
	if err != nil {
		return fmt.Errorf("--start-by: %w", err)
	}
	endTime, err := busclient.ParseBound(*endBy, now)
	if err != nil {
		return fmt.Errorf("--end-by: %w", err)
	}
	text, err := flagValue("--prompt", *prompt, openFlagFile, stdin)
	if err != nil {
		return err
	}
	if text == "" {
		return errors.New("--prompt is empty")
	}
	selector, err := parseRequirements(*selectorText)
	if err != nil {
		return fmt.Errorf("selector: %w", err)
	}
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	result, err := client.Submit(ctx, busclient.SubmitInput{
		Agent: *agent, Model: *model, Selector: selector, Prompt: text, Files: files, Credentials: credentials, Requested: requested, Outputs: outputs, Git: git, GitChanges: *gitChanges,
		Continue: *continueRun, StartBy: startTime, EndBy: endTime,
	})
	if err != nil {
		return err
	}
	command, err := waitCommand(*configFile)
	if err != nil {
		return err
	}
	output := submitted(result, skippedHidden, command)
	// The run's ID prints before the wait in text, so a caller holds it however the wait ends.
	if !*wait || *format == "" {
		if err := render(stdout, *format, output, func(w io.Writer) error { return writeSubmitted(w, stderr, output, hidden) }); err != nil || !*wait {
			return err
		}
	}
	reply, notes, err := awaitRun(ctx, client, result.RunID, 0, false, *outputsDir)
	if reply.ID != "" {
		output.Result = &reply
	} else if err != nil {
		output.Error = waitFailure(err)
	}
	// A run still going at the wait's end is collected later with the command submit's value names.
	if exit := (*exitError)(nil); errors.As(err, &exit) && exit.code == timeoutCode {
		err = &exitError{timeoutCode, &hintedError{err: exit.err, next: output.Next}}
	}
	renderErr := render(stdout, *format, output, func(w io.Writer) error {
		if output.Result == nil {
			return nil
		}
		fmt.Fprintln(w)
		return writeReply(w, stderr, *output.Result, notes)
	})
	return cmp.Or(err, renderErr)
}

// outputFlag parses NAME into outputs, refusing the suffixes earlier versions took with the hint for each.
func outputFlag(outputs *[]wire.ExpectedOutput) func(string) error {
	return func(value string) error {
		fields := strings.Split(value, ":")
		switch {
		case slices.Contains(fields[1:], "required"):
			return errors.New("outputs are always required; drop :required")
		case slices.Contains(fields[1:], "s3"):
			return errors.New("outputs move to S3 by size; drop :s3")
		case len(fields) != 1:
			return fmt.Errorf("want <name>, not %q", value)
		}
		*outputs = append(*outputs, wire.ExpectedOutput{Name: fields[0]})
		return nil
	}
}

// stdin is a variable so tests can give submit a prompt on standard input.
var stdin io.Reader = os.Stdin

// resultGrace is how long past a run's task_ended_by result waits by default: operator.UploadGrace, while the run's S3
// outputs may still upload, and 30 s for the collection pass after it. resultFloor is the least it waits, so a finished
// run's result stays readable however late result runs, since Await bounds the whole feed replay. Variables so tests
// shorten them.
var (
	resultGrace = operator.UploadGrace + 30*time.Second
	resultFloor = time.Minute
)

// defaultWaitTimeout covers a run at the default task_started_by and task_ended_by, from its submission; a variable so
// tests shorten it.
var defaultWaitTimeout = busclient.DefaultStartBy + busclient.DefaultEndBy

// resultDeadline is the bound result waits to without --timeout and the MCP result tool offers retry_after within, from
// what this host recorded of the run: endBy plus resultGrace; with no task_ended_by recorded, as hosts wrote before it
// was, submitted plus defaultWaitTimeout; zero with no record of the run.
func resultDeadline(submitted, endBy time.Time) time.Time {
	switch {
	case !endBy.IsZero():
		return endBy.Add(resultGrace)
	case !submitted.IsZero():
		return submitted.Add(defaultWaitTimeout)
	}
	return time.Time{}
}

// resultBound is result's wait with no --timeout: until resultDeadline, at least resultFloor; with no record of the run,
// defaultWaitTimeout from now.
func resultBound(submitted, endBy time.Time) time.Duration {
	deadline := resultDeadline(submitted, endBy)
	if deadline.IsZero() {
		return defaultWaitTimeout
	}
	return max(time.Until(deadline), resultFloor)
}

// resultTimeout is the timeout result reports, on exit 6 and in the MCP reply, for a run unfinished at resultDeadline:
// its recorded task_ended_by plus resultGrace, or, with none recorded, defaultWaitTimeout from its submission.
func resultTimeout(submitted, endBy time.Time) string {
	if endBy.IsZero() {
		return fmt.Sprintf("the run has not ended within %s of its submission, the wait for a run with no recorded task_ended_by (%s)", defaultWaitTimeout, submitted.Add(defaultWaitTimeout).UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("the run has not ended by its task_ended_by plus the upload grace (%s)", endBy.Add(resultGrace).UTC().Format(time.RFC3339))
}

// streamRetry separates a failed read of a run's transcript that logs follows from the next, and bounds each wait for
// more of it.
const streamRetry = progressInterval

// exitError is an error wherry exits with code for.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }

func (e *exitError) Unwrap() error { return e.err }

// stateCodes are result's exit codes for a run that ends in a state other than COMPLETED, and timeoutCode for its
// timeout passing with the run still going.
var stateCodes = map[wire.TaskState]int{
	wire.TaskStateFailed: 2, wire.TaskStateCanceled: 3, wire.TaskStateRejected: 4,
}

const timeoutCode = 6

func runWait(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	const waitUsage = "usage: wherry host result <run-id> [--timeout <duration>] [--outputs-dir <dir>] [--format json|yaml] [--config-file <file>]"
	flags := flag.NewFlagSet("result", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	timeout := flags.Duration("timeout", 0, "wait timeout (default: the run's task_ended_by plus 10m30s, at least 1m; 2h10m from its submission without a recorded task_ended_by, from now without a record of the run)")
	outputsDir := flags.String("outputs-dir", "", "directory for the run's outputs (default: <state_dir>/runs/<run-id>/outputs)")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	flags.Usage = func() {
		fmt.Fprintln(stderr, waitUsage)
		printFlags(flags)
	}
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New(waitUsage)
	}
	explicit := wasSet(flags, "timeout")
	if explicit && *timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	reply, notes, err := awaitRun(ctx, client, positional[0], *timeout, explicit, *outputsDir)
	if reply.ID == "" {
		return err
	}
	renderErr := render(stdout, *format, reply, func(w io.Writer) error { return writeReply(w, stderr, reply, notes) })
	return cmp.Or(err, renderErr)
}

// awaitRun waits for runID to end, up to timeout when explicit, else to its resultBound, and collects its outputs into
// outputsDir. It returns the run's reply, its message the whole reply text, with the error result exits with: the
// timeout's, the unclaimed note, a failed collect's, a state other than COMPLETED's, or the count of outputs that
// failed verification; a reply with no run is a failure with nothing to print. A run unfinished at the wait's end has
// its message begin not ended by <instant>.
func awaitRun(ctx context.Context, client *busclient.Host, runID string, timeout time.Duration, explicit bool, outputsDir string) (waitReply, waitNotes, error) {
	submitted, endBy := client.RecordedBounds(runID)
	if !explicit {
		timeout = resultBound(submitted, endBy)
	}
	end := time.Now().Add(timeout)
	result, err := client.Await(ctx, runID, timeout)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		reply, pending := waitReply{ID: runID}, waitNotes{pending: true}
		if status, statusErr := client.LastStatus(ctx, runID); statusErr == nil {
			reply, pending.waiting, pending.cancel = pendingReply(runID, status), status.Waiting, status.CancelRequested
		}
		late := "not ended by " + end.UTC().Format(time.RFC3339)
		reply.Message = notes(late, reply.Message)
		return reply, pending, &exitError{timeoutCode, errors.New(late)}
	}
	if err != nil {
		return waitReply{}, waitNotes{}, err
	}
	collected, collectErr := client.Collect(ctx, runID, result, outputsDir)
	// A collect that wrote its outputs but could not record them lists them all the same; its error follows.
	if collectErr != nil && len(collected.Outputs) == 0 {
		return waitReply{}, waitNotes{}, collectErr
	}
	reply := awaitedReply(runID, result, collected)
	if result.Status.Message != nil {
		texts := make([]string, 0, len(result.Status.Message.Parts))
		for _, part := range result.Status.Message.Parts {
			if replyPreview(result, part) {
				texts = append(texts, string(result.Reply.Data))
				continue
			}
			texts = append(texts, partText(part))
		}
		reply.Message = strings.Join(texts, "\n")
	}
	if whole := result.Reply; whole != nil {
		reply.Reply = &replyFile{SHA256: whole.SHA256, Size: whole.Size, Cut: whole.Cut, Rejected: whole.Rejected}
	}
	switch state := result.Status.State; {
	case result.Unclaimed != "":
		return reply, waitNotes{pending: true, cancel: result.CancelRequested}, errors.New(result.Unclaimed)
	case collectErr != nil:
		return reply, waitNotes{}, collectErr
	case state != wire.TaskStateCompleted:
		code, ok := stateCodes[state]
		if !ok {
			code = 1
		}
		return reply, waitNotes{}, &exitError{code, fmt.Errorf("run ended in %s", textState(string(state)))}
	case len(collected.Rejected) > 0:
		return reply, waitNotes{}, fmt.Errorf("%d outputs failed verification", len(collected.Rejected))
	}
	return reply, waitNotes{}, nil
}

// waitNotes are what text prints for a run with no reply, unfinished at the wait's end or unclaimed, in place of its
// message: why it waits and the cancel waiting for a claim, as status prints them.
type waitNotes struct {
	pending         bool
	waiting, cancel string
}

// waitFailure is a failed wait as submit's value carries it, as the MCP tool's does.
func waitFailure(err error) *toolError {
	mapped := toolFailure(err)
	if errors.As(err, new(*busclient.CollectError)) {
		mapped = collectFailure(err)
	}
	failed, _ := mapped.(*toolError)
	return failed
}

func runStatus(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("status", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		return err
	}
	if len(positional) > 1 {
		return errors.New("usage: wherry host status [<run-id>] [--format json|yaml] [--config-file <file>]")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	if len(positional) == 0 {
		runs, err := client.Runs(ctx)
		if err != nil {
			return err
		}
		output := statusOf(runs)
		return render(stdout, *format, output, func(w io.Writer) error { return writeRuns(w, stderr, output) })
	}
	result, err := client.Status(ctx, positional[0])
	if err != nil {
		return err
	}
	output := statusOf(busclient.RunsResult{Runs: []busclient.StatusResult{result}, Skipped: result.Skipped})
	return render(stdout, *format, output, func(w io.Writer) error { return writeRun(w, stderr, result) })
}

// replyPreview reports whether part is the preview of result's verified reply, which prints whole in its place.
func replyPreview(result busclient.AwaitResult, part wire.Part) bool {
	if result.Reply == nil || result.Reply.Rejected != "" || result.Task == nil || len(result.Task.Artifacts) == 0 || len(result.Task.Artifacts[0].Parts) == 0 {
		return false
	}
	return part.Data == nil && partText(part) == partText(result.Task.Artifacts[0].Parts[0])
}

func partText(part wire.Part) string {
	switch {
	case part.Raw != nil:
		return fmt.Sprintf("[raw %s %d bytes]", part.MediaType, len(part.Raw))
	case part.URL != "":
		return fmt.Sprintf("[url %s]", part.URL)
	case part.Data != nil:
		return string(part.Data)
	}
	return part.Text
}

func runEvents(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("events", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	format := formatFlag(flags)
	shorten(flags, "F", "c")
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New("usage: wherry host events <run-id> [--format json|yaml] [--config-file <file>]")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	defer func() { err = inFormat(err, *format) }()
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	result, err := client.Events(ctx, positional[0])
	if err != nil {
		return err
	}
	output := eventsOf(positional[0], result)
	return render(stdout, *format, output, func(w io.Writer) error { return writeEvents(w, stderr, output) })
}

func runLogs(ctx context.Context, client *busclient.Host, args []string, stdout, stderr io.Writer) error {
	const logsUsage = "usage: wherry host logs <run-id> [--follow] [--config-file <file>]"
	flags := flag.NewFlagSet("logs", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config-file", "", "host configuration file")
	follow := flags.Bool("follow", false, "print lines as the agent prints them until the run ends")
	shorten(flags, "c", "f")
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New(logsUsage)
	}
	runID := positional[0]
	client, closeClient, err := commandClient(client, *configFile, stderr)
	if err != nil {
		return err
	}
	defer closeClient()
	// printed is the seq past which lines are yet to print; lines print in seq order and once each.
	printed := int64(-1)
	printLines := func(lines []busclient.TranscriptLine) {
		for _, line := range busclient.ViewLines(lines) {
			if line.Seq <= printed {
				continue
			}
			printed = line.Seq
			switch part := line.Part; {
			case part.MediaType == wire.ReferenceMediaType:
				var pointer wire.Reference
				json.Unmarshal(part.Data, &pointer) // validation decoded it
				writeWarning(stderr, fmt.Sprintf("line at offset %d not stored (sha256 %s, %d bytes)", line.Seq, pointer.SHA256, pointer.Size), nil)
			case part.Raw != nil:
				fmt.Fprintf(stdout, "%s\n", part.Raw)
			default:
				fmt.Fprintln(stdout, part.Text)
			}
		}
	}
	if *follow {
		stream := client.StreamTranscript(runID)
		for {
			transcript, err := stream.Next(ctx)
			if errors.Is(err, busclient.ErrRunNotFound) || ctx.Err() != nil {
				return err
			}
			if err != nil {
				// A failed read is retried; the transcript read once the run ends holds every line.
				select {
				case <-ctx.Done():
				case <-time.After(streamRetry):
				}
				continue
			}
			printLines(transcript.Lines)
			if stream.Ended() {
				break
			}
			waitCtx, stopWait := context.WithTimeout(ctx, streamRetry)
			stream.Wait(waitCtx)
			stopWait()
		}
	}
	result, err := client.Transcript(ctx, runID)
	if err != nil {
		return err
	}
	printLines(result.Lines)
	warnRedacted(stderr, result.Redacted)
	warnSkipped(stderr, result.Skipped)
	return nil
}

// parseRequirements reads key=v|v (In), key!=v|v (NotIn), key (Exists) and !key (DoesNotExist), comma-separated.
func parseRequirements(value string) ([]wire.Requirement, error) {
	requirements := []wire.Requirement{}
	if value == "" {
		return requirements, nil
	}
	for _, term := range strings.Split(value, ",") {
		requirement := wire.Requirement{Key: term, Operator: wire.OpExists}
		if key, values, ok := strings.Cut(term, "!="); ok {
			requirement = wire.Requirement{Key: key, Operator: wire.OpNotIn, Values: strings.Split(values, "|")}
		} else if key, values, ok := strings.Cut(term, "="); ok {
			requirement = wire.Requirement{Key: key, Operator: wire.OpIn, Values: strings.Split(values, "|")}
		} else if key, ok := strings.CutPrefix(term, "!"); ok {
			requirement = wire.Requirement{Key: key, Operator: wire.OpDoesNotExist}
		}
		requirements = append(requirements, requirement)
	}
	if err := wire.ValidateRequirements(requirements); err != nil {
		return nil, err
	}
	return requirements, nil
}

func wasSet(flags *flag.FlagSet, name string) bool {
	found := false
	flags.Visit(func(set *flag.Flag) {
		// A one-letter alias sets its long flag.
		if long := flags.Lookup(name); set.Name == name || shortFlags[set.Name] == name && long != nil && long.Value == set.Value {
			found = true
		}
	})
	return found
}
