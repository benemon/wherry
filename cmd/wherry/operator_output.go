package main

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/benemon/wherry/internal/operator"
)

// operatorDocs is the docs site the operator's doc: lines name pages of.
const operatorDocs = "https://benemon.github.io/wherry/"

// receiverInstallPages are the plugin types with an install guide of their own, install-receiver-<type>.
var receiverInstallPages = []string{"kubernetes", "nomad", "systemd"}

// receiverDoc is the install guide for config's receiver: its plugin type's when every profile names that one type and
// the type has a guide, else the install overview.
func receiverDoc(config operator.ReceiverConfig) string {
	kinds := map[string]bool{}
	for _, profile := range config.Profiles {
		kinds[profile.Plugin] = true
	}
	if kind := slices.Collect(maps.Keys(kinds)); len(kind) == 1 && slices.Contains(receiverInstallPages, kind[0]) {
		return operatorDocs + "install-receiver-" + kind[0]
	}
	return operatorDocs + "install"
}

// verb is action as an action line prints it, marked when nothing was written.
func verb(action string, dryRun bool) string {
	if dryRun {
		return action + " (dry run)"
	}
	return action
}

// instant is t as the operator's output prints an instant: RFC 3339 in UTC, to the second.
func instant(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// writeWarnings prints each of warnings as a Warning: line.
func writeWarnings(w io.Writer, warnings []string) error {
	for _, warning := range warnings {
		if err := writeWarning(w, warning, nil, nil); err != nil {
			return err
		}
	}
	return nil
}

// operatorInitialised is what operator init prints.
type operatorInitialised struct {
	Principal    string `json:"principal"`
	PasswordFile string `json:"password_file"`
	Action       string `json:"action"`
}

// credentialProblem is a live host with no credential ID, none, or on its enrolment password, enrolment.
type credentialProblem struct {
	Tenant     string `json:"tenant"`
	Host       string `json:"host"`
	Credential string `json:"credential"`
}

func credentialProblems(problems []operator.CredentialProblem) []credentialProblem {
	out := []credentialProblem{}
	for _, problem := range problems {
		out = append(out, credentialProblem{problem.Tenant, problem.Host, problem.Credential})
	}
	return out
}

// writeCredentialProblems prints each problem as a Warning: line with the command that resolves it.
func writeCredentialProblems(w io.Writer, problems []credentialProblem) error {
	for _, problem := range problems {
		identity := fmt.Sprintf("tenant=%s host=%s", problem.Tenant, problem.Host)
		var err error
		if problem.Credential == "enrolment" {
			err = writeWarning(w, identity+" is on its enrolment password", []hint{{Command: "wherry operator list requests"}}, nil)
		} else {
			err = writeWarning(w, identity+" has no credential ID", []hint{{Command: fmt.Sprintf("wherry operator revoke --tenant %s --host %s", problem.Tenant, problem.Host)}}, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// leftoverTopic is a topic removal left, with its owner and retained offsets.
type leftoverTopic struct {
	Topic     string `json:"topic"`
	Tenant    string `json:"tenant,omitempty"`
	Host      string `json:"host,omitempty"`
	Receiver  string `json:"receiver,omitempty"`
	Pool      string `json:"pool,omitempty"`
	Offsets   int64  `json:"offsets"`
	HoldsKeys bool   `json:"holds_keys"`
}

// checked is what operator check prints: ok unless a host has a credential problem, which leftovers never are.
type checked struct {
	OK          bool                `json:"ok"`
	Credentials []credentialProblem `json:"credentials"`
	Leftovers   []leftoverTopic     `json:"leftovers"`
}

func checkedOf(problems []operator.CredentialProblem, leftovers []operator.Leftover) checked {
	report := checked{OK: len(problems) == 0, Credentials: credentialProblems(problems), Leftovers: []leftoverTopic{}}
	for _, l := range leftovers {
		report.Leftovers = append(report.Leftovers, leftoverTopic{l.Topic, l.Tenant, l.Host, l.Receiver, l.Pool, l.Offsets, l.Kept})
	}
	return report
}

// writeChecked prints the leftovers' table and the credential problems as warnings, or check: ok with neither.
func writeChecked(stdout, stderr io.Writer, report checked) error {
	if len(report.Credentials) == 0 && len(report.Leftovers) == 0 {
		_, err := fmt.Fprintln(stdout, "check: ok")
		return err
	}
	if len(report.Leftovers) > 0 {
		var rows [][]string
		for _, l := range report.Leftovers {
			rows = append(rows, []string{l.Topic, l.Tenant, l.Host, l.Receiver, l.Pool, fmt.Sprint(l.Offsets), fmt.Sprint(l.HoldsKeys)})
		}
		if err := writeTable(stdout, stderr, "leftovers", []string{"topic", "tenant", "host", "receiver", "pool", "offsets", "holds keys"}, rows); err != nil {
			return err
		}
	}
	return writeCredentialProblems(stderr, report.Credentials)
}

type tenantsListed struct {
	Tenants []listedTenant `json:"tenants"`
}

type listedTenant struct {
	Tenant string   `json:"tenant"`
	Pools  []string `json:"pools"`
	Hosts  []string `json:"hosts"`
}

type hostsListed struct {
	Hosts []listedHost `json:"hosts"`
}

type listedHost struct {
	Tenant string `json:"tenant"`
	Host   string `json:"host"`
}

type poolsListed struct {
	Pools []listedPool `json:"pools"`
}

type listedPool struct {
	Pool string `json:"pool"`
}

type receiversListed struct {
	Receivers []listedReceiver `json:"receivers"`
}

type listedReceiver struct {
	Receiver string `json:"receiver"`
	Pool     string `json:"pool"`
}

type listedRequest struct {
	Request string `json:"request"`
	Tenant  string `json:"tenant"`
	Host    string `json:"host"`
	Kind    string `json:"kind"`
	State   string `json:"state"`
}

type requestsListed struct {
	Requests     []listedRequest     `json:"requests"`
	BadSignature int                 `json:"bad_signature"`
	Credentials  []credentialProblem `json:"credentials"`
}

func requestsListedOf(list operator.RequestList) requestsListed {
	listed := requestsListed{Requests: []listedRequest{}, BadSignature: list.BadSignatures, Credentials: credentialProblems(list.Credentials)}
	for _, r := range list.Requests {
		listed.Requests = append(listed.Requests, listedRequest{r.Request, r.Tenant, r.Host, r.Kind, r.State})
	}
	return listed
}

func writeRequestsListed(stdout, stderr io.Writer, listed requestsListed) error {
	var rows [][]string
	for _, r := range listed.Requests {
		rows = append(rows, []string{r.Request, r.Tenant, r.Host, r.Kind, r.State})
	}
	if err := writeTable(stdout, stderr, "requests", []string{"request", "tenant", "host", "kind", "state"}, rows); err != nil {
		return err
	}
	if listed.BadSignature > 0 {
		if err := writeWarning(stderr, fmt.Sprintf("%d requests have a bad signature", listed.BadSignature), nil, nil); err != nil {
			return err
		}
	}
	return writeCredentialProblems(stderr, listed.Credentials)
}

// poolApplied is what applying a pool prints; File is set only when the guided path wrote the file.
type poolApplied struct {
	Pool   string `json:"pool"`
	Action string `json:"action"`
	File   string `json:"file,omitempty"`
	DryRun bool   `json:"dry_run"`
}

// receiverApplied is what apply --receiver prints. Bundle is set only when a bundle was written, and Restart when the
// receiver must be restarted on it.
type receiverApplied struct {
	Receiver         string `json:"receiver"`
	Action           string `json:"action"`
	Bundle           string `json:"bundle,omitempty"`
	Restart          bool   `json:"restart"`
	Doc              string `json:"doc"`
	LocalConfig      string `json:"local_config,omitempty"`
	LocalConfigState string `json:"local_config_state,omitempty"`
	DryRun           bool   `json:"dry_run"`
}

func writeReceiverApplied(w io.Writer, applied receiverApplied) error {
	var results []pair
	if applied.Bundle != "" {
		results = append(results, pair{"bundle", applied.Bundle})
		if applied.Restart {
			results = append(results, pair{"restart", "true"})
		}
		results = append(results, pair{"doc", applied.Doc})
	}
	if applied.LocalConfig != "" {
		results = append(results, pair{"local_config", applied.LocalConfig}, pair{"local_config_state", applied.LocalConfigState})
	}
	return writeAction(w, []pair{{"receiver", applied.Receiver}}, verb(applied.Action, applied.DryRun), results, nil, nil)
}

// tenantChanged, entitlementChanged and requestChanged are what a command changing one tenant, entitlement or request
// prints: its identity and action.
type tenantChanged struct {
	Tenant string `json:"tenant"`
	Action string `json:"action"`
}

type entitlementChanged struct {
	Tenant string `json:"tenant"`
	Pool   string `json:"pool"`
	Action string `json:"action"`
}

type requestChanged struct {
	Request string `json:"request"`
	Action  string `json:"action"`
}

// removalStep is a revocation step as remove reports it.
type removalStep struct {
	Step     int    `json:"step"`
	Name     string `json:"name"`
	Complete bool   `json:"complete"`
	Until    string `json:"until,omitempty"`
}

// stepName is step's name, marked done when an earlier run completed it.
func stepName(step operator.RevocationStep) string {
	if step.Done {
		return step.Name + " (done)"
	}
	return step.Name
}

// removalProgress prints each step as it completes, and step 5 as it starts instead, keeping its end in until, so the
// wait shows as a wait and not a hang; a failed step is the command's error.
func removalProgress(w io.Writer, until *time.Time) operator.RevocationProgress {
	return func(step operator.RevocationStep) {
		switch {
		case !step.Until.IsZero():
			*until = step.Until
			fmt.Fprintf(w, "[5/6] waiting until %s\n", instant(step.Until))
		case step.Complete && step.Number != 5:
			fmt.Fprintf(w, "[%d/6] %s\n", step.Number, stepName(step))
		}
	}
}

type principalRemoved struct {
	Tenant   string        `json:"tenant,omitempty"`
	Host     string        `json:"host,omitempty"`
	Receiver string        `json:"receiver,omitempty"`
	Action   string        `json:"action"`
	Steps    []removalStep `json:"steps"`
}

type poolSuspended struct {
	Pool     string   `json:"pool"`
	Action   string   `json:"action"`
	Warnings []string `json:"warnings"`
}

type rotatedTask struct {
	Run         string   `json:"run"`
	Tenant      string   `json:"tenant"`
	KeyID       string   `json:"key_id"`
	Credentials []string `json:"credentials"`
	Appended    string   `json:"appended"`
}

// poolRotated is what rotate --pool prints: the suspect keys, the oldest retained task and its age at now, and every
// retained task wrapped to a suspect key.
type poolRotated struct {
	Pool          string        `json:"pool"`
	Action        string        `json:"action"`
	SuspectKeys   []string      `json:"suspect_keys"`
	OldestTask    string        `json:"oldest_task,omitempty"`
	OldestTaskAge string        `json:"oldest_task_age,omitempty"`
	Tasks         []rotatedTask `json:"tasks"`
	Warnings      []string      `json:"warnings"`
}

func poolRotatedOf(pool string, report operator.RotateReport, now time.Time) poolRotated {
	rotated := poolRotated{Pool: pool, Action: "rotated", SuspectKeys: report.SuspectKeys, Tasks: []rotatedTask{},
		Warnings: []string{"tasks deleted by retention are not listed"}}
	if report.OldestMS != 0 {
		oldest := time.UnixMilli(report.OldestMS)
		rotated.OldestTask, rotated.OldestTaskAge = instant(oldest), now.Sub(oldest).Truncate(time.Second).String()
	}
	for _, task := range report.Tasks {
		rotated.Tasks = append(rotated.Tasks, rotatedTask{task.Run, task.Tenant, task.KeyID, task.Credentials, instant(time.UnixMilli(task.AppendedMS))})
	}
	return rotated
}

func writePoolRotated(stdout, stderr io.Writer, rotated poolRotated) error {
	if err := writeAction(stdout, []pair{{"pool", rotated.Pool}}, rotated.Action, nil, nil, nil); err != nil {
		return err
	}
	rows := []pair{{"suspect_keys", cellList(rotated.SuspectKeys)}}
	if rotated.OldestTask != "" {
		rows = append(rows, pair{"oldest_task", rotated.OldestTask}, pair{"oldest_task_age", rotated.OldestTaskAge})
	}
	fmt.Fprintln(stdout)
	if err := writeKeyValue(stdout, rows); err != nil {
		return err
	}
	var tasks [][]string
	for _, task := range rotated.Tasks {
		tasks = append(tasks, []string{task.Run, task.Tenant, task.KeyID, cellList(task.Credentials), task.Appended})
	}
	if len(tasks) > 0 {
		fmt.Fprintln(stdout)
	}
	if err := writeTable(stdout, stderr, "tasks", []string{"run", "tenant", "key_id", "credentials", "appended"}, tasks); err != nil {
		return err
	}
	return writeWarnings(stderr, rotated.Warnings)
}

// hostBundled is what rotate --storage and revoke print: the host's bundle and the host init that installs it.
type hostBundled struct {
	Tenant   string   `json:"tenant"`
	Host     string   `json:"host"`
	Bundle   string   `json:"bundle"`
	Action   string   `json:"action"`
	Next     []hint   `json:"next,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

func writeHostBundled(stdout, stderr io.Writer, bundled hostBundled) error {
	if err := writeAction(stdout, []pair{{"tenant", bundled.Tenant}, {"host", bundled.Host}}, bundled.Action, []pair{{"bundle", bundled.Bundle}}, bundled.Next, nil); err != nil {
		return err
	}
	return writeWarnings(stderr, bundled.Warnings)
}

// requestApproved is one request of an approve pass: its action, or its error with the commands that follow it.
type requestApproved struct {
	Request string `json:"request"`
	Tenant  string `json:"tenant,omitempty"`
	Host    string `json:"host,omitempty"`
	Action  string `json:"action,omitempty"`
	Error   string `json:"error,omitempty"`
	Next    []hint `json:"next,omitempty"`
	Alt     []hint `json:"alt,omitempty"`
}

type requestsApproved struct {
	Requests []requestApproved `json:"requests"`
}

func requestApprovedOf(outcome operator.RequestOutcome) requestApproved {
	approved := requestApproved{Request: outcome.Request, Tenant: outcome.Tenant, Host: outcome.Host, Action: outcome.Action}
	if outcome.Err == nil {
		return approved
	}
	approved.Action, approved.Error = "", outcome.Err.Error()
	revoke := hint{Command: fmt.Sprintf("wherry operator revoke --tenant %s --host %s", outcome.Tenant, outcome.Host)}
	switch {
	case outcome.Open:
		approved.Error = fmt.Sprintf("request=%s still approving; the broker may still apply it", outcome.Request)
		approved.Next, approved.Alt = []hint{{Command: "wherry operator approve " + outcome.Request}}, []hint{revoke}
	case outcome.Revoke:
		approved.Next = []hint{revoke}
	}
	return approved
}

// writeRequestsApproved prints an action line on stdout for each request approved or expired and an Error: block on
// stderr for each that failed.
func writeRequestsApproved(stdout, stderr io.Writer, approved requestsApproved) error {
	for _, request := range approved.Requests {
		var err error
		if request.Error != "" {
			err = writeNote(stderr, "Error: "+request.Error, request.Next, request.Alt)
		} else {
			err = writeAction(stdout, []pair{{"request", request.Request}, {"tenant", request.Tenant}, {"host", request.Host}}, request.Action, nil, nil, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// storageRecorded is what storage --tenant prints: the file holding the pair and the rotation that refreshes each live
// host's bundle with it.
type storageRecorded struct {
	Tenant  string `json:"tenant"`
	Storage string `json:"storage"`
	Action  string `json:"action"`
	Next    []hint `json:"next"`
}

// sortedHosts is tenant's live hosts in state, by name.
func sortedHosts(state operator.State, tenant string) []string {
	var hosts []string
	for _, principal := range slices.Sorted(maps.Keys(state.Hosts)) {
		host := state.Hosts[principal]
		if host.Tenant == tenant && !state.Ended[principal] && !state.Revoking[principal] {
			hosts = append(hosts, host.Name)
		}
	}
	return hosts
}

// listed is the live objects of kind in state, as list prints them.
func listed(state operator.State, kind, tenant string) (any, error) {
	tenants := slices.Sorted(maps.Keys(state.Tenants))
	if tenant != "" {
		if ended, ok := state.Tenants[tenant]; !ok || ended {
			return nil, fmt.Errorf("no tenant by that name")
		}
		tenants = []string{tenant}
	}
	switch kind {
	case "tenants":
		list := tenantsListed{[]listedTenant{}}
		for _, tenant := range tenants {
			if !state.Tenants[tenant] {
				pools := slices.Sorted(maps.Keys(state.Entitlements[tenant]))
				list.Tenants = append(list.Tenants, listedTenant{tenant, append([]string{}, pools...), append([]string{}, sortedHosts(state, tenant)...)})
			}
		}
		return list, nil
	case "hosts":
		list := hostsListed{[]listedHost{}}
		for _, tenant := range tenants {
			if !state.Tenants[tenant] {
				for _, host := range sortedHosts(state, tenant) {
					list.Hosts = append(list.Hosts, listedHost{tenant, host})
				}
			}
		}
		return list, nil
	case "pools":
		list := poolsListed{[]listedPool{}}
		for _, pool := range slices.Sorted(maps.Keys(state.Pools)) {
			list.Pools = append(list.Pools, listedPool{pool})
		}
		return list, nil
	}
	list := receiversListed{[]listedReceiver{}}
	for _, receiver := range slices.Sorted(maps.Keys(state.Receivers)) {
		if principal := operator.ReceiverPrincipal(receiver); !state.Ended[principal] && !state.Revoking[principal] {
			list.Receivers = append(list.Receivers, listedReceiver{receiver, state.Receivers[receiver].Pool})
		}
	}
	return list, nil
}

// writeListed prints list as its table; hosts of one tenant leave out the tenant column.
func writeListed(stdout, stderr io.Writer, list any, tenant string) error {
	var rows [][]string
	switch list := list.(type) {
	case tenantsListed:
		for _, t := range list.Tenants {
			rows = append(rows, []string{t.Tenant, cellList(t.Pools), cellList(t.Hosts)})
		}
		return writeTable(stdout, stderr, "tenants", []string{"tenant", "pools", "hosts"}, rows)
	case hostsListed:
		for _, h := range list.Hosts {
			if tenant != "" {
				rows = append(rows, []string{h.Host})
			} else {
				rows = append(rows, []string{h.Tenant, h.Host})
			}
		}
		if tenant != "" {
			return writeTable(stdout, stderr, "hosts", []string{"host"}, rows)
		}
		return writeTable(stdout, stderr, "hosts", []string{"tenant", "host"}, rows)
	case poolsListed:
		for _, p := range list.Pools {
			rows = append(rows, []string{p.Pool})
		}
		return writeTable(stdout, stderr, "pools", []string{"pool"}, rows)
	case receiversListed:
		for _, r := range list.Receivers {
			rows = append(rows, []string{r.Receiver, r.Pool})
		}
		return writeTable(stdout, stderr, "receivers", []string{"receiver", "pool"}, rows)
	}
	return fmt.Errorf("unknown list %T", list)
}

// lockWaitWarning is the warning lockOperator prints while another command holds operator.lock: interrupting a revoke
// or remove is safe, an approve's is not.
func lockWaitWarning(holder *operatorLockHolder) string {
	if holder == nil {
		return "operator.lock held by another operator command"
	}
	fact := fmt.Sprintf("operator.lock held by %q (pid %d on %s)", holder.Command, holder.PID, holder.Host)
	if holder.Verb == "revoke" || holder.Verb == "remove" {
		return fact + "; to go first, interrupt it and run it again afterwards"
	}
	return fact + "; do not interrupt it"
}
