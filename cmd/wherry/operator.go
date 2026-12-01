package main

import (
	"cmp"
	"context"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/benemon/wherry/internal/operator"
	"github.com/benemon/wherry/internal/wire"
	"github.com/twmb/franz-go/pkg/kgo"
	"gopkg.in/yaml.v3"
)

// operatorUsage is each operator verb's usage, under "" the operator's. A verb with several forms lists them with |.
var operatorUsage = map[string]string{
	"":        "usage: wherry operator <init|check|view|list|show|apply|add|remove|allow|deny|suspend|resume|rotate|approve|reject|revoke|storage> [--dir <dir>]",
	"init":    "usage: wherry operator init [--dir <dir>] [--broker <addr>] [--super-user <name> --super-user-password @<file>|@-] [--super-user-mechanism SCRAM-SHA-512|SCRAM-SHA-256] [--ca-cert <pem>|@<file>|@-]",
	"check":   "usage: wherry operator check",
	"view":    "usage: wherry operator view [--dir <dir>] [--window 24h] [--port <n>] [--external-url <url>]",
	"list":    "usage: wherry operator list tenants|pools|receivers|requests | list hosts [--tenant <tenant>]",
	"show":    "usage: wherry operator show --receiver <receiver>",
	"apply":   "usage: wherry operator apply --pool <file> [--dry-run] | apply --receiver <file> [--dry-run] | apply --receiver <file> --force",
	"add":     "usage: wherry operator add --tenant <tenant> | add --tenant <tenant> --host <host>",
	"remove":  "usage: wherry operator remove --tenant <tenant> | remove --tenant <tenant> --host <host> [--timeout <duration>] | remove --receiver <receiver> [--timeout <duration>]",
	"allow":   "usage: wherry operator allow --tenant <tenant> --pool <pool>",
	"deny":    "usage: wherry operator deny --tenant <tenant> --pool <pool>",
	"suspend": "usage: wherry operator suspend --pool <pool>",
	"resume":  "usage: wherry operator resume --pool <pool>",
	"rotate":  "usage: wherry operator rotate --pool <pool> [--suspect-key <kid>]... | rotate --tenant <tenant> --host <host> --storage",
	"approve": "usage: wherry operator approve <id>|--all",
	"reject":  "usage: wherry operator reject <id>",
	"revoke":  "usage: wherry operator revoke --tenant <tenant> --host <host>",
	"storage": "usage: wherry operator storage --tenant <tenant> [-]",
}

// operatorForm is one form of a verb: the resource flags it takes, sorted, the other options allowed beside --dir, and
// the one of them the form needs, which says what a verb spanning several things acts on.
type operatorForm struct {
	resources []string
	options   []string
	required  string
}

// operatorForms are each verb's forms. A verb's resource flags are matched against them as a set, so a missing, extra
// or mixed resource flag fits no form and is the verb's usage error; an option outside the matched form is refused by
// name. list takes --tenant for hosts alone, which operatorArgs checks against the kind. Every verb but view takes
// --format beside --dir.
var operatorForms = map[string][]operatorForm{
	"init":    {{options: []string{"broker", "super-user", "super-user-password", "super-user-mechanism", "ca-cert"}}},
	"check":   {{}},
	"view":    {{options: []string{"window", "port", "external-url"}}},
	"list":    {{}, {resources: []string{"tenant"}}},
	"show":    {{resources: []string{"receiver"}}},
	"apply":   {{resources: []string{"pool"}, options: []string{"dry-run"}}, {resources: []string{"receiver"}, options: []string{"dry-run", "force"}}},
	"add":     {{resources: []string{"tenant"}}, {resources: []string{"host", "tenant"}}},
	"remove":  {{resources: []string{"tenant"}}, {resources: []string{"host", "tenant"}, options: []string{"timeout"}}, {resources: []string{"receiver"}, options: []string{"timeout"}}},
	"allow":   {{resources: []string{"pool", "tenant"}}},
	"deny":    {{resources: []string{"pool", "tenant"}}},
	"suspend": {{resources: []string{"pool"}}},
	"resume":  {{resources: []string{"pool"}}},
	"rotate":  {{resources: []string{"pool"}, options: []string{"suspect-key"}}, {resources: []string{"host", "tenant"}, options: []string{"storage"}, required: "storage"}},
	"approve": {{options: []string{"all"}}},
	"reject":  {{}},
	"revoke":  {{resources: []string{"host", "tenant"}}},
	"storage": {{resources: []string{"tenant"}}},
}

// operatorResources are the resource flags, each naming one object of its kind.
var operatorResources = []string{"host", "pool", "receiver", "tenant"}

// listKinds are what list takes positionally.
var listKinds = []string{"tenants", "pools", "receivers", "hosts", "requests"}

func runOperator(args []string, stdout, stderr io.Writer) (err error) {
	// An error once the flags parsed prints in the format they asked for.
	format := ""
	defer func() {
		if err != nil && format != "" {
			err = formatErr{err, format}
		}
	}()
	// Each command's first dial is inside it, so a broker certificate the connection does not trust is explained here,
	// once, naming the working directory's operator.yaml, whose ca_cert takes the CA, and whether it holds one; init
	// explains its own, naming the file it writes, and an explanation made is left as it is.
	ca := operator.CASetting{File: "operator.yaml"}
	defer func() { err = operator.ExplainUnknownAuthority(err, ca) }()
	pos, options, err := operatorArgs(args)
	if len(pos) > 0 && operatorUsage[pos[0]] == "" {
		return errors.New("unknown operator command")
	}
	if errors.Is(err, flag.ErrHelp) {
		if len(pos) > 0 {
			fmt.Fprintln(stderr, operatorUsage[pos[0]])
		} else {
			fmt.Fprintln(stderr, operatorUsage[""])
		}
	}
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return errors.New(operatorUsage[""])
	}
	if err := checkFormat(options["format"]); err != nil {
		return err
	}
	format = options["format"]
	command := pos[0]
	switch {
	case command == "list" && len(pos) == 2 && slices.Contains(listKinds, pos[1]):
	case command == "approve" && len(pos) == 2 && options["all"] == "":
	case command == "reject" && len(pos) == 2:
	case command == "approve" && len(pos) == 1 && options["all"] != "":
	case command == "storage" && (len(pos) == 1 || (len(pos) == 2 && pos[1] == "-")):
	case command != "list" && command != "storage" && len(pos) == 1:
	default:
		return errors.New(operatorUsage[command])
	}
	dir := cmp.Or(options["dir"], ".")
	ca.File = filepath.Join(dir, ca.File)
	ctx := context.Background()
	if command == "init" {
		// Every init mints a new password, so a rerun over a kept one configures the principal again.
		passwordFile := filepath.Join(dir, "operator.password")
		action := "created"
		if _, err := os.Stat(passwordFile); err == nil {
			action = "configured"
		}
		if err := operatorInit(ctx, dir, options, stderr); err != nil {
			return err
		}
		initialised := operatorInitialised{Principal: operator.OperatorPrincipal, PasswordFile: passwordFile, Action: action}
		return render(stdout, format, initialised, func(w io.Writer) error {
			return writeAction(w, []pair{{"principal", initialised.Principal}}, action, []pair{{"password_file", passwordFile}}, nil, nil)
		})
	}
	service, config, err := operatorService(dir)
	ca.Set = config.CACert != ""
	if err != nil {
		return err
	}
	defer service.Operator.Close()
	defer func() {
		if err := service.Tracing.Close(); err != nil {
			fmt.Fprintln(stderr, "wherry: tracing:", err)
		}
	}()
	pool, receiver, tenant, host := options["pool"], options["receiver"], options["tenant"], options["host"]
	// One operator pass, revoke or removal at a time; a receiver's removal orders against none of them.
	if command == "approve" || command == "reject" || command == "revoke" || command == "remove" && receiver == "" {
		release, err := lockOperator(filepath.Join(dir, "operator.lock"), command, args, stderr)
		if err != nil {
			return err
		}
		defer release()
	}
	switch command {
	case "apply":
		_, dryRun := options["dry-run"]
		if pool != "" {
			_, statErr := os.Stat(pool)
			path, directory, err := objectFile(ctx, dir, "pools", pool, dryRun, stderr, poolFields, promptPool)
			if err != nil {
				return err
			}
			config, err := readPoolConfig(path, directory)
			if err != nil {
				return err
			}
			action, err := service.PoolApplied(ctx, config.Name, config.Terms, dryRun)
			if err != nil {
				return err
			}
			applied := poolApplied{Pool: config.Name, Action: action, DryRun: dryRun}
			var results []pair
			// The guided path wrote the file only when it was missing.
			if errors.Is(statErr, os.ErrNotExist) {
				applied.File = path
				results = append(results, pair{"file", path})
			}
			return render(stdout, format, applied, func(w io.Writer) error {
				return writeAction(w, []pair{{"pool", applied.Pool}}, verb(action, dryRun), results, nil, nil)
			})
		}
		_, force := options["force"]
		prompt := func(q *questions, name string) (any, error) {
			state, err := service.LoadState(q.ctx)
			if err != nil {
				return nil, err
			}
			return promptReceiver(q, name, state, service.Broker)
		}
		if force {
			prompt = nil
		}
		path, directory, err := objectFile(ctx, dir, "receivers", receiver, dryRun, stderr, receiverFields, prompt)
		if err != nil {
			return err
		}
		var config operator.ReceiverConfig
		if force {
			head, err := readReceiverHead(path, directory)
			if err != nil {
				return err
			}
			config.Receiver, config.Broker = head.Name, head.Broker
		} else {
			config, err = readReceiverConfig(path, directory)
			if err != nil {
				return err
			}
		}
		receiver = config.Receiver
		state, err := service.LoadState(ctx)
		if err != nil {
			return err
		}
		current, exists := state.Receivers[receiver]
		bundle, err := bundlePath(dir, "receivers", false, receiver)
		if err != nil {
			return err
		}
		if force {
			if !exists || dryRun {
				return errors.New("usage: wherry operator apply --receiver <file> --force: --force gives an existing receiver a new password and bundle only")
			}
			broker := config.Broker
			if broker == "" {
				if currentBundle, readErr := operator.ReadBundle(bundle); readErr == nil {
					broker = currentBundle.Broker
				} else {
					broker = service.Broker
				}
			}
			if _, err := bundlePath(dir, "receivers", true, receiver); err != nil {
				return err
			}
			if err := service.ReceiverReissue(ctx, receiver, broker, bundle); err != nil {
				return err
			}
			applied := receiverApplied{Receiver: receiver, Action: "reissued", Bundle: bundle, Restart: true, Doc: receiverDoc(current)}
			return render(stdout, format, applied, func(w io.Writer) error { return writeReceiverApplied(w, applied) })
		}
		config.Broker = cmp.Or(config.Broker, service.Broker)
		if exists && config.Pool != "" && config.Pool != current.Pool {
			return errors.New("receiver cannot move pool")
		}
		if !exists && config.Pool == "" {
			return fmt.Errorf("%s names no pool", path)
		}
		var recorded operator.ReceiverConfig
		changed := true
		if exists {
			recorded, changed, err = service.ReceiverUpdated(ctx, config, true)
		} else {
			recorded, err = service.ReceiverCheck(ctx, config)
		}
		if err != nil {
			return err
		}
		localConfig, localState, err := receiverLocalFile(ctx, dir, receiver, path, directory, dryRun, stderr, config)
		if err != nil {
			return err
		}
		if dryRun {
			return showReceiver(stdout, format, recorded, nil)
		}
		applied := receiverApplied{Receiver: receiver, Action: "created", Doc: receiverDoc(recorded), LocalConfig: localConfig, LocalConfigState: localState}
		// The bundle directories are made, or hardened to 0700, only once both configurations have passed their checks.
		if _, err := bundlePath(dir, "receivers", true, receiver); err != nil {
			return err
		}
		if exists {
			// Only the bundle's password can carry a new broker, so a missing bundle is refused before recording.
			kept, err := operator.ReadBundle(bundle)
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%s does not exist, so a new broker could not reach the receiver; --force gives the receiver a new password and bundle", bundle)
			} else if errors.Is(err, operator.ErrBundleCA) {
				return fmt.Errorf("%w; --force gives the receiver a new password and bundle", err)
			} else if err != nil {
				return err
			}
			// A kept bundle of another principal would be rewritten as this receiver's and handed to it; refused before
			// the record changes, as a host refresh refuses one.
			if principal := operator.ReceiverPrincipal(receiver); kept.Principal != principal {
				return fmt.Errorf("%s is the bundle of %s, not of %s", bundle, kept.Principal, principal)
			}
			if _, err := service.ReceiverUpdate(ctx, config, false); err != nil {
				return err
			}
			written, err := refreshBundle(bundle, kept, service.Bundle(config.Broker, kept.Principal, kept.Password))
			if err != nil {
				return err
			}
			// A new broker reaches the receiver only in its bundle, which it reads as it starts.
			applied.Action = "unchanged"
			if changed || written {
				applied.Action = "configured"
			}
			if written {
				applied.Bundle, applied.Restart = bundle, true
			}
		} else {
			if err := service.ReceiverAdd(ctx, config, config.Broker, bundle); err != nil {
				return err
			}
			applied.Bundle = bundle
		}
		return render(stdout, format, applied, func(w io.Writer) error { return writeReceiverApplied(w, applied) })
	case "show":
		state, err := service.LoadState(ctx)
		if err != nil {
			return err
		}
		config, ok := state.Receivers[receiver]
		if !ok {
			return errors.New("no receiver by that name")
		}
		liveness, err := readReceiverLiveness(ctx, service, state, receiver)
		if err != nil {
			return err
		}
		return showReceiver(stdout, format, config, liveness)
	case "add":
		if host == "" {
			if err := service.TenantAdd(ctx, tenant); errors.Is(err, operator.ErrTenantExists) {
				state, loadErr := service.LoadState(ctx)
				if loadErr != nil {
					return errors.Join(err, loadErr)
				}
				if state.Tenants[tenant] {
					return fmt.Errorf("tenant=%s ended", tenant)
				}
				return fmt.Errorf("tenant=%s exists", tenant)
			} else if err != nil {
				return err
			}
			added := tenantChanged{Tenant: tenant, Action: "created"}
			return render(stdout, format, added, func(w io.Writer) error {
				return writeAction(w, []pair{{"tenant", tenant}}, added.Action, nil, nil, nil)
			})
		}
		bundle, err := bundlePath(dir, "hosts", true, tenant, host)
		if err != nil {
			return err
		}
		if err := service.HostAdd(ctx, tenant, host, bundle); errors.Is(err, operator.ErrHostExists) {
			return &hintedError{err: fmt.Errorf("tenant=%s host=%s exists", tenant, host), next: []hint{{Command: fmt.Sprintf("wherry operator revoke --tenant %s --host %s", tenant, host)}}}
		} else if err != nil {
			return err
		}
		added := hostAdded{Tenant: tenant, Host: host, Action: "created", Bundle: bundle, Next: []hint{hostInitHint(bundle)}}
		return render(stdout, format, added, func(w io.Writer) error {
			return writeAction(w, []pair{{"tenant", tenant}, {"host", host}}, added.Action, []pair{{"bundle", bundle}}, added.Next, nil)
		})
	case "storage":
		// A trailing - takes the pair from standard input.
		return tenantStorage(ctx, service, dir, tenant, len(pos) == 2, format, stdout, stderr)
	case "list":
		if pos[1] == "requests" {
			list, err := service.ListRequests(ctx, time.Now())
			if err != nil {
				return err
			}
			listed := requestsListedOf(list)
			return render(stdout, format, listed, func(w io.Writer) error { return writeRequestsListed(w, stderr, listed) })
		}
		state, err := service.LoadState(ctx)
		if err != nil {
			return err
		}
		list, err := listed(state, pos[1], tenant)
		if err != nil {
			return err
		}
		return render(stdout, format, list, func(w io.Writer) error { return writeListed(w, stderr, list, tenant) })
	case "allow", "deny":
		state, err := service.LoadState(ctx)
		if err != nil {
			return err
		}
		entitled := state.Entitlements[tenant][pool]
		changed := entitlementChanged{Tenant: tenant, Pool: pool, Action: "allowed"}
		if command == "allow" {
			err = service.TenantPoolAdd(ctx, tenant, pool)
		} else {
			changed.Action = "denied"
			err = service.TenantPoolRemove(ctx, tenant, pool)
		}
		if err != nil {
			return err
		}
		if entitled == (command == "allow") {
			changed.Action = "unchanged"
		}
		return render(stdout, format, changed, func(w io.Writer) error {
			return writeAction(w, []pair{{"tenant", tenant}, {"pool", pool}}, changed.Action, nil, nil, nil)
		})
	case "suspend", "resume":
		acknowledged, err := service.PoolSuspendAcknowledged(ctx, pool, command == "suspend", stderr)
		if err != nil {
			return err
		}
		suspended := poolSuspended{Pool: pool, Action: map[string]string{"suspend": "suspended", "resume": "resumed"}[command], Warnings: []string{}}
		if !acknowledged {
			suspended.Warnings = append(suspended.Warnings, "no custodian yet")
		}
		return render(stdout, format, suspended, func(w io.Writer) error {
			if err := writeAction(w, []pair{{"pool", pool}}, suspended.Action, nil, nil, nil); err != nil {
				return err
			}
			return writeWarnings(stderr, suspended.Warnings)
		})
	case "rotate":
		if host != "" {
			// The bundle must already be kept, so no directory is made.
			bundle, err := bundlePath(dir, "hosts", false, tenant, host)
			if err != nil {
				return err
			}
			changed, err := service.HostRefresh(ctx, tenant, host, bundle)
			if err != nil {
				return err
			}
			refreshed := hostBundled{Tenant: tenant, Host: host, Bundle: bundle, Action: "unchanged"}
			if changed {
				refreshed.Action, refreshed.Next = "refreshed", []hint{hostInitHint(bundle)}
			}
			return render(stdout, format, refreshed, func(w io.Writer) error { return writeHostBundled(w, stderr, refreshed) })
		}
		var suspects []string
		if options["suspect-key"] != "" {
			suspects = strings.Split(options["suspect-key"], "\n")
		}
		report, err := service.PoolRotateKey(ctx, pool, suspects, stderr)
		if err != nil {
			return err
		}
		rotated := poolRotatedOf(pool, report, time.Now())
		return render(stdout, format, rotated, func(w io.Writer) error { return writePoolRotated(w, stderr, rotated) })
	case "approve":
		_, all := options["all"]
		id := ""
		if !all {
			id = pos[1]
		}
		outcomes, err := service.ApproveRequests(ctx, id, all, time.Now())
		if err != nil && len(outcomes) == 0 {
			return err
		}
		approved := requestsApproved{Requests: []requestApproved{}}
		for _, outcome := range outcomes {
			approved.Requests = append(approved.Requests, requestApprovedOf(outcome))
		}
		if renderErr := render(stdout, format, approved, func(w io.Writer) error { return writeRequestsApproved(w, stderr, approved) }); renderErr != nil {
			return renderErr
		}
		// Each failure printed with its request.
		if errors.Is(err, operator.ErrUnfinished) {
			return quietExit(1)
		}
		return err
	case "reject":
		if err := service.RejectRequest(ctx, pos[1]); err != nil {
			return err
		}
		rejected := requestChanged{Request: pos[1], Action: "rejected"}
		return render(stdout, format, rejected, func(w io.Writer) error {
			return writeAction(w, []pair{{"request", rejected.Request}}, rejected.Action, nil, nil, nil)
		})
	case "revoke":
		bundle, err := bundlePath(dir, "hosts", false, tenant, host)
		if err != nil {
			return err
		}
		wait, err := service.RevokeHostSCRAM(ctx, tenant, host, bundle)
		if err != nil {
			return err
		}
		revoked := hostBundled{Tenant: tenant, Host: host, Bundle: bundle, Action: "revoked", Next: []hint{hostInitHint(bundle)},
			Warnings: []string{fmt.Sprintf("a session opened with the old password can last up to %s more", wait)}}
		return render(stdout, format, revoked, func(w io.Writer) error { return writeHostBundled(w, stderr, revoked) })
	case "remove":
		if host == "" && receiver == "" {
			if !wire.ValidName(tenant) {
				return errors.New("invalid tenant name")
			}
			if err := service.TenantRemove(ctx, tenant); err != nil {
				return err
			}
			if err := os.RemoveAll(filepath.Join(dir, "bundles", "hosts", tenant)); err != nil {
				return err
			}
			removed := tenantChanged{Tenant: tenant, Action: "removed"}
			return render(stdout, format, removed, func(w io.Writer) error {
				return writeAction(w, []pair{{"tenant", tenant}}, removed.Action, nil, nil, nil)
			})
		}
		timeout, err := time.ParseDuration(cmp.Or(options["timeout"], "0s"))
		if err != nil {
			return err
		}
		if _, given := options["timeout"]; given && timeout <= 0 {
			return errors.New("--timeout must be positive; omit it to compute the safe wait from the broker's timeouts")
		}
		topic := operator.ReceiverTopic(receiver)
		if host != "" {
			topic = operator.HostTopic(tenant, host)
		}
		probe := revocationProbe(service, topic)
		var until time.Time
		progress := removalProgress(stderr, &until)
		var result operator.RevocationResult
		var bundle string
		if host != "" {
			result = service.RevokeHost(ctx, tenant, host, timeout, probe, progress)
			bundle, err = bundlePath(dir, "hosts", false, tenant, host)
		} else {
			result = service.RevokeReceiver(ctx, receiver, timeout, probe, progress)
			bundle, err = bundlePath(dir, "receivers", false, receiver)
		}
		if !result.Complete {
			for _, step := range result.Steps {
				if step.Err != nil {
					return fmt.Errorf("[%d/6] %s: %w", step.Number, stepName(step), step.Err)
				}
			}
			return errors.New("revocation incomplete")
		}
		if err != nil {
			return err
		}
		// The bundle's principal can never log in again, so the file is only a password to keep safe; a rerun after an
		// already-ended result deletes a bundle an earlier failure left.
		if err := os.Remove(bundle); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("revocation complete; delete %s: %w", bundle, err)
		}
		removed := principalRemoved{Tenant: tenant, Host: host, Receiver: receiver, Action: "removed", Steps: []removalStep{}}
		identity := []pair{{"receiver", receiver}}
		if host != "" {
			identity = []pair{{"tenant", tenant}, {"host", host}}
		}
		for _, step := range result.Steps {
			done := removalStep{Step: step.Number, Name: stepName(step), Complete: step.Complete}
			if step.Number == 5 && !until.IsZero() {
				done.Until = instant(until)
			}
			removed.Steps = append(removed.Steps, done)
		}
		return render(stdout, format, removed, func(w io.Writer) error {
			return writeAction(w, identity, removed.Action, nil, nil, nil)
		})
	case "check":
		if err := service.Check(ctx); err != nil {
			return err
		}
		state, err := service.LoadState(ctx)
		if err != nil {
			return err
		}
		// What removal left is reported only once every check passes; leftovers are no failure.
		leftovers, err := service.Leftovers(ctx)
		if err != nil {
			return err
		}
		report := checkedOf(operator.CredentialReport(state), leftovers)
		return render(stdout, format, report, func(w io.Writer) error { return writeChecked(w, stderr, report) })
	case "view":
		return operatorView(ctx, service, options, stdout, stderr)
	default:
		return errors.New("unknown operator command")
	}
}

// hostAdded is what add --tenant --host prints.
type hostAdded struct {
	Tenant string `json:"tenant"`
	Host   string `json:"host"`
	Action string `json:"action"`
	Bundle string `json:"bundle"`
	Next   []hint `json:"next"`
}

// hostInitHint is the host init that installs the host bundle at bundle, on the host.
func hostInitHint(bundle string) hint {
	return hint{Command: "wherry host init " + filepath.Base(bundle), Where: "host"}
}

// revocationProbe is the probe a remove runs: the service's, which asks every broker as the principal. A variable so
// tests on a fake broker, whose authorisation answers differ from Kafka's, can decide the probe's outcome.
var revocationProbe = func(service *operator.Service, topic string) func(context.Context, string, string) error {
	return service.Probe(topic)
}

// receiverLiveness is a receiver's status and the time of its latest authorised advertisement, which the operator reads
// as a host does, verifying the receiver's signature against its key topic.
type receiverLiveness struct {
	Status         string    `yaml:"status" json:"status"`
	LastAdvertised time.Time `yaml:"last_advertised,omitempty" json:"last_advertised,omitzero"`
}

func readReceiverLiveness(ctx context.Context, service *operator.Service, state operator.State, receiver string) (*receiverLiveness, error) {
	pool := state.Receivers[receiver].Pool
	reader := operator.NewReader(service.Operator)
	defer reader.Close()
	keys, err := reader.ReadKeys(ctx, operator.PoolKeyTopics(state, pool))
	if err != nil {
		return nil, err
	}
	now := time.Now()
	// Every age, so a receiver that stopped advertising shows as stale with the time it was last heard, not as silent.
	ads, err := reader.ReadAdvertisements(ctx, state, keys, []string{pool}, now, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	liveness := &receiverLiveness{Status: operator.ReceiverStatus(state, ads, receiver, now)}
	if ad, advertised := ads[receiver]; advertised && liveness.Status != "ended" {
		liveness.LastAdvertised = time.UnixMilli(ad.AtMS).UTC()
	}
	return liveness, nil
}

// quoted is a string YAML prints double-quoted.
type quoted string

func (q quoted) MarshalYAML() (any, error) {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: string(q)}, nil
}

// showReceiver writes the receiver's liveness, when given, then its resolved profiles and plugin pins as YAML, the
// document --format yaml prints too, or as JSON. A dry run gives none: the record it would hold has no receiver to be
// live.
func showReceiver(out io.Writer, format string, config operator.ReceiverConfig, liveness *receiverLiveness) error {
	type shown struct {
		operator.ProfileSettings `yaml:",inline"`
		Signature                quoted `yaml:"signature" json:"signature"`
		Topic                    string `yaml:"topic" json:"topic"`
	}
	profiles := make([]shown, 0, len(config.Profiles))
	for _, profile := range config.Profiles {
		// The record decodes numbers as float64, which YAML would print as 1e+06.
		profile.Config = integral(profile.Config).(map[string]any)
		signature := quoted(operator.Signature(profile.Agent, profile.Labels))
		if profile.Replicas == 1 {
			profile.Replicas = 0
		}
		profiles = append(profiles, shown{profile, signature, operator.SignatureTopic(config.Pool, profile.Agent, profile.Labels)})
	}
	document := struct {
		*receiverLiveness `yaml:",inline"`
		PluginSHA256      map[string]string `yaml:"plugin_sha256,omitempty" json:"plugin_sha256,omitempty"`
		Profiles          []shown           `yaml:"profiles" json:"profiles"`
	}{liveness, config.PluginSHA256, profiles}
	if format == "json" {
		return renderJSON(out, document)
	}
	encoded, err := yaml.Marshal(document)
	if err != nil {
		return err
	}
	_, err = out.Write(encoded)
	return err
}

// integral is value with each whole float64 within it as an int64.
func integral(value any) any {
	switch value := value.(type) {
	case float64:
		if value == math.Trunc(value) && math.Abs(value) < 1<<53 {
			return int64(value)
		}
	case map[string]any:
		for key, inner := range value {
			value[key] = integral(inner)
		}
	case []any:
		for i, inner := range value {
			value[i] = integral(inner)
		}
	}
	return value
}

func operatorArgs(args []string) ([]string, map[string]string, error) {
	flags := flag.NewFlagSet("operator", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	for _, name := range []string{"file", "timeout", "dir", "format", "broker", "super-user", "super-user-password", "super-user-mechanism", "ca-cert", "window", "port", "external-url"} {
		flags.String(name, "", "")
	}
	var suspects []string
	flags.Func("suspect-key", "", func(value string) error {
		if value == "" {
			return errors.New("a key id is required")
		}
		suspects = append(suspects, value)
		return nil
	})
	flags.Bool("dry-run", false, "")
	flags.Bool("force", false, "")
	flags.Bool("storage", false, "")
	flags.Bool("all", false, "")
	shorten(flags, "d", "F")
	// A resource flag names one object, so one given twice or empty fits no form.
	resources := map[string]string{}
	malformed := false
	for _, name := range operatorResources {
		flags.Func(name, "", func(value string) error {
			if _, repeated := resources[name]; repeated || value == "" {
				malformed = true
			}
			resources[name] = value
			return nil
		})
	}
	positional, err := parseAnywhere(flags, args)
	if err != nil {
		// A resource flag given last with no value is empty like one given as --name=, not the flag package's error.
		if name, missing := strings.CutPrefix(err.Error(), "flag needs an argument: -"); missing && slices.Contains(operatorResources, name) && len(positional) > 0 && operatorUsage[positional[0]] != "" {
			err = errors.New(operatorUsage[positional[0]])
		}
		return positional, nil, err
	}
	options := map[string]string{}
	flags.Visit(func(option *flag.Flag) {
		getter, ok := option.Value.(flag.Getter)
		if !ok {
			return
		}
		if set, ok := getter.Get().(bool); ok && !set {
			return
		}
		// A one-letter alias is its long flag's second name.
		options[cmp.Or(shortFlags[option.Name], option.Name)] = option.Value.String()
	})
	if len(suspects) > 0 {
		options["suspect-key"] = strings.Join(suspects, "\n")
	}
	if len(positional) == 0 {
		return positional, options, nil
	}
	verb := positional[0]
	forms, known := operatorForms[verb]
	if !known {
		return positional, options, nil
	}
	given := slices.Sorted(maps.Keys(resources))
	at := slices.IndexFunc(forms, func(form operatorForm) bool { return slices.Equal(form.resources, given) })
	if malformed || at < 0 || (verb == "list" && len(given) > 0 && (len(positional) < 2 || positional[1] != "hosts")) {
		return positional, nil, errors.New(operatorUsage[verb])
	}
	for _, name := range slices.Sorted(maps.Keys(options)) {
		if !slices.Contains(forms[at].options, name) && !slices.Contains(given, name) && name != "dir" && (name != "format" || verb == "view") {
			return nil, nil, fmt.Errorf("unknown option --%s", name)
		}
	}
	if required := forms[at].required; required != "" && options[required] == "" {
		return positional, nil, errors.New(operatorUsage[verb])
	}
	for name, value := range resources {
		options[name] = value
	}
	return positional, options, nil
}

func readYAML(path string, value any) error {
	if path == "" {
		return errors.New("required file option is missing")
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return operator.DecodeYAML(encoded, value)
}

func validateObjectName(path, name string) error {
	if name == "" {
		return fmt.Errorf("%s: name is required", path)
	}
	if !wire.ValidName(name) {
		return fmt.Errorf("%s: %q is not a valid name", path, name)
	}
	return nil
}

// receiverPlugin and receiverProfile are a plugin's and a profile's entries in a receiver config, in either form. A nil
// label value is a null.
type receiverPlugin struct {
	Labels   map[string]*string `yaml:"labels"`
	Config   map[string]any     `yaml:"config"`
	Profiles []receiverProfile  `yaml:"profiles"`
}

type receiverProfile struct {
	Name     string             `yaml:"name"`
	Agent    string             `yaml:"agent"`
	Replicas int                `yaml:"replicas,omitempty"`
	Labels   map[string]*string `yaml:"labels"`
	Config   map[string]any     `yaml:"config"`
}

// readReceiverConfig decodes a receiver file or directory in profile recorded order.
func readReceiverConfig(path string, directory bool) (operator.ReceiverConfig, error) {
	if !directory {
		var file struct {
			receiverHead `yaml:",inline"`
			Plugins      map[string]receiverPlugin `yaml:"plugins"`
		}
		if err := readYAML(path, &file); err != nil {
			return operator.ReceiverConfig{}, err
		}
		if err := validateObjectName(path, file.Name); err != nil {
			return operator.ReceiverConfig{}, err
		}
		var plugins []plugin
		for kind, value := range file.Plugins {
			where := fmt.Sprintf("%s: plugins.%s", path, kind)
			plugins = append(plugins, plugin{where, kind, value.Labels, value.Config, labelled(where, "profiles", value.Profiles)})
		}
		return receiverConfig(file.receiverHead, plugins)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return operator.ReceiverConfig{}, err
	}
	for _, entry := range entries {
		if name := entry.Name(); !strings.HasPrefix(name, ".") && name != "receiver.yaml" && name != "config.yaml" && name != "plugins" {
			return operator.ReceiverConfig{}, fmt.Errorf("%s does not belong in a receiver config directory", filepath.Join(path, name))
		}
	}
	var receiver struct {
		receiverHead `yaml:",inline"`
	}
	if err := readYAML(filepath.Join(path, "receiver.yaml"), &receiver); err != nil {
		return operator.ReceiverConfig{}, err
	}
	if err := validateObjectName(filepath.Join(path, "receiver.yaml"), receiver.Name); err != nil {
		return operator.ReceiverConfig{}, err
	}
	kinds, err := os.ReadDir(filepath.Join(path, "plugins"))
	if err != nil {
		return operator.ReceiverConfig{}, err
	}
	var plugins []plugin
	for _, kind := range kinds {
		dir := filepath.Join(path, "plugins", kind.Name())
		if strings.HasPrefix(kind.Name(), ".") {
			continue
		}
		if !kind.IsDir() {
			return operator.ReceiverConfig{}, fmt.Errorf("%s is not a plugin directory", dir)
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			return operator.ReceiverConfig{}, err
		}
		for _, file := range files {
			if name := file.Name(); !strings.HasPrefix(name, ".") && name != "plugin.yaml" && name != "profiles" {
				return operator.ReceiverConfig{}, fmt.Errorf("%s does not belong in a plugin directory", filepath.Join(dir, name))
			}
		}
		var settings struct {
			Labels map[string]*string `yaml:"labels"`
			Config map[string]any     `yaml:"config"`
		}
		if err := readYAML(filepath.Join(dir, "plugin.yaml"), &settings); err != nil && !errors.Is(err, os.ErrNotExist) {
			return operator.ReceiverConfig{}, fmt.Errorf("%s: %w", filepath.Join(dir, "plugin.yaml"), err)
		}
		profiles, err := readEntries[receiverProfile](filepath.Join(dir, "profiles"))
		if err != nil {
			return operator.ReceiverConfig{}, err
		}
		plugins = append(plugins, plugin{dir, kind.Name(), settings.Labels, settings.Config, profiles})
	}
	return receiverConfig(receiver.receiverHead, plugins)
}

// readReceiverHead reads a receiver file's head alone: apply --receiver PATH --force takes its name and broker and
// applies nothing else.
func readReceiverHead(path string, directory bool) (receiverHead, error) {
	headPath := path
	if directory {
		headPath = filepath.Join(path, "receiver.yaml")
	}
	var file struct {
		receiverHead `yaml:",inline"`
		Plugins      map[string]any `yaml:"plugins"`
	}
	if err := readYAML(headPath, &file); err != nil {
		return receiverHead{}, err
	}
	return file.receiverHead, validateObjectName(headPath, file.Name)
}

// plugin is a decoded plugin entry with the place it was read from, which errors name.
type plugin struct {
	where, kind string
	labels      map[string]*string
	config      map[string]any
	profiles    []entry[receiverProfile]
}

// entry is a decoded profile with the place it was read from, which errors name.
type entry[T any] struct {
	where string
	value T
}

func labelled[T any](path, list string, values []T) []entry[T] {
	entries := make([]entry[T], len(values))
	for i, value := range values {
		entries[i] = entry[T]{fmt.Sprintf("%s.%s[%d]", path, list, i), value}
	}
	return entries
}

// readEntries decodes each .yaml file in dir, in name order.
func readEntries[T any](dir string) ([]entry[T], error) {
	files, err := yamlFiles(dir)
	if err != nil {
		return nil, err
	}
	var entries []entry[T]
	for _, file := range files {
		var value T
		if err := readYAML(file, &value); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		entries = append(entries, entry[T]{file, value})
	}
	return entries, nil
}

// receiverHead is a receiver config's pool, plugin pins and the broker address its bundle names, empty for the
// operator's.
type receiverHead struct {
	Name         string            `yaml:"name"`
	Pool         string            `yaml:"pool"`
	PluginSHA256 map[string]string `yaml:"plugin_sha256"`
	Broker       string            `yaml:"broker"`
}

// receiverConfig merges plugin defaults into profiles in recorded order.
func receiverConfig(head receiverHead, plugins []plugin) (operator.ReceiverConfig, error) {
	config := operator.ReceiverConfig{Receiver: head.Name, Pool: head.Pool, PluginSHA256: head.PluginSHA256, Broker: head.Broker}
	if config.PluginSHA256 == nil {
		config.PluginSHA256 = map[string]string{}
	}
	if len(plugins) == 0 {
		return config, errors.New("receiver config holds no plugins")
	}
	slices.SortFunc(plugins, func(a, b plugin) int { return strings.Compare(a.kind, b.kind) })
	names := map[string]bool{}
	for _, p := range plugins {
		if !wire.ValidName(p.kind) {
			return config, fmt.Errorf("%s: plugin %q is not a valid name", p.where, p.kind)
		}
		if len(p.profiles) == 0 {
			return config, fmt.Errorf("%s holds no profiles", p.where)
		}
		labels := nullable(p.labels)
		for field, values := range map[string]map[string]any{"labels": labels, "config": p.config} {
			if path := nullAt(values, ""); path != "" {
				return config, fmt.Errorf("%s: plugin %s sets %s key %s to null", p.where, p.kind, field, path)
			}
		}
		for _, e := range p.profiles {
			profile := e.value
			if names[profile.Name] {
				return config, fmt.Errorf("%s: profile name %q is repeated", e.where, profile.Name)
			}
			names[profile.Name] = true
			merged, err := merge(p.config, profile.Config, "")
			if err != nil {
				return config, fmt.Errorf("%s: profile %q: config %w", e.where, profile.Name, err)
			}
			// A null deletes a key; inside a list it has nothing to delete, and no plugin receives one.
			if path := nullAt(merged, ""); path != "" {
				return config, fmt.Errorf("%s: profile %q: config %s is null inside a list", e.where, profile.Name, path)
			}
			if name, ok := merged["credential"]; ok {
				if _, ok := name.(string); !ok {
					return config, fmt.Errorf("%s: profile %q: credential is not a string", e.where, profile.Name)
				}
			}
			mergedLabels, err := merge(labels, nullable(profile.Labels), "")
			if err != nil {
				return config, fmt.Errorf("%s: profile %q: labels %w", e.where, profile.Name, err)
			}
			settings := operator.ProfileSettings{Name: profile.Name, Plugin: p.kind, Agent: profile.Agent, Replicas: profile.Replicas, Config: merged}
			for key, value := range mergedLabels {
				if settings.Labels == nil {
					settings.Labels = map[string]string{}
				}
				settings.Labels[key] = value.(string)
			}
			config.Profiles = append(config.Profiles, settings)
		}
	}
	return config, nil
}

// merge is over laid on base, changing neither: maps merge key by key, over winning on every leaf it sets; any other
// value of over, a list included, replaces base's whole; and a null in over removes base's key, or is dropped where
// base has none. A map against a scalar or a list at one key is refused naming its dotted path.
func merge(base, over map[string]any, path string) (map[string]any, error) {
	merged := maps.Clone(base)
	if merged == nil {
		merged = map[string]any{}
	}
	for key, value := range over {
		at := strings.TrimPrefix(path+"."+key, ".")
		inherited, ok := merged[key]
		baseMap, baseIsMap := inherited.(map[string]any)
		overMap, overIsMap := value.(map[string]any)
		switch {
		case value == nil:
			delete(merged, key)
		case ok && baseIsMap != overIsMap:
			return nil, fmt.Errorf("key %s is a map at one level and not at the other", at)
		case overIsMap:
			var err error
			if merged[key], err = merge(baseMap, overMap, at); err != nil {
				return nil, err
			}
		default:
			merged[key] = value
		}
	}
	return merged, nil
}

// nullAt is the dotted path of a null in values, a list element written as path[i], empty without one.
func nullAt(values map[string]any, path string) string {
	for key, value := range values {
		if found := nullIn(value, strings.TrimPrefix(path+"."+key, ".")); found != "" {
			return found
		}
	}
	return ""
}

func nullIn(value any, at string) string {
	switch value := value.(type) {
	case nil:
		return at
	case map[string]any:
		return nullAt(value, at)
	case []any:
		for i, element := range value {
			if found := nullIn(element, fmt.Sprintf("%s[%d]", at, i)); found != "" {
				return found
			}
		}
	}
	return ""
}

// nullable is labels as merge takes them, a nil value staying a null.
func nullable(labels map[string]*string) map[string]any {
	values := map[string]any{}
	for key, value := range labels {
		values[key] = nil
		if value != nil {
			values[key] = *value
		}
	}
	return values
}

type poolConfig struct {
	Name           string `yaml:"name"`
	operator.Terms `yaml:",inline"`
}

func readPoolConfig(path string, directory bool) (poolConfig, error) {
	var config poolConfig
	if !directory {
		if err := readYAML(path, &config); err != nil {
			return config, err
		}
		return config, validateObjectName(path, config.Name)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return config, err
	}
	for _, entry := range entries {
		if name := entry.Name(); !strings.HasPrefix(name, ".") && name != "pool.yaml" && name != "agents" {
			return config, fmt.Errorf("%s does not belong in a pool config directory", filepath.Join(path, name))
		}
	}
	head := filepath.Join(path, "pool.yaml")
	if err := readYAML(head, &config); err != nil {
		return config, err
	}
	if err := validateObjectName(head, config.Name); err != nil {
		return config, err
	}
	if len(config.Agents) > 0 {
		return config, fmt.Errorf("%s: agents belong in %s", head, filepath.Join(path, "agents"))
	}
	files, err := yamlFiles(filepath.Join(path, "agents"))
	if err != nil {
		return config, err
	}
	if len(files) == 0 {
		return config, fmt.Errorf("%s holds no agents", filepath.Join(path, "agents"))
	}
	for _, file := range files {
		var agent operator.AgentTerms
		if err := readYAML(file, &agent); err != nil {
			return config, fmt.Errorf("%s: %w", file, err)
		}
		config.Agents = append(config.Agents, agent)
	}
	return config, nil
}

// yamlFiles lists dir's files in lexical order and rejects anything other
// than a .yaml file, so a misnamed file fails instead of being skipped.
func yamlFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		file := filepath.Join(dir, entry.Name())
		if entry.IsDir() || filepath.Ext(file) != ".yaml" {
			return nil, fmt.Errorf("%s is not a .yaml file", file)
		}
		files = append(files, file)
	}
	return files, nil
}

// superUserKafka connects to broker as the Kafka super user with password and mechanism, verifying the broker against
// roots.
var superUserKafka = func(broker, user, password, mechanism string, roots *x509.CertPool) (*kgo.Client, error) {
	opts, err := operator.SuperUserKafkaOpts(broker, user, password, mechanism, roots)
	if err != nil {
		return nil, fmt.Errorf("broker %w", err)
	}
	return kgo.NewClient(append(opts, kgo.FetchIsolationLevel(kgo.ReadCommitted()))...)
}

// operatorKafka connects to broker as user with password, verifying the broker against roots.
var operatorKafka = func(broker, user, password string, roots *x509.CertPool) (*kgo.Client, error) {
	opts, err := operator.KafkaOpts(broker, user, password, roots)
	if err != nil {
		return nil, fmt.Errorf("broker %w", err)
	}
	return kgo.NewClient(append(opts, kgo.FetchIsolationLevel(kgo.ReadCommitted()))...)
}
