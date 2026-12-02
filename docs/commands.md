# Commands

[Key concepts](concepts.md) explains the model. The
[wherry A2A extension](a2a-extension-v1.md) specifies the records.
Use the configuration guide for your role:
[operator](configuration-operator.md), [receiver](configuration-receiver.md) or [host](configuration-host.md).
[MCP tools](mcp.md) lists the tools served by `wherry host mcp`.

## Command tree

Every command but `version` and the shortcuts runs under its role's word. Operator commands name their pool,
receiver or tenant and host as a flag, and `approve` and `reject` a request by its ID:

| Role | Commands |
| --- | --- |
| Operator | [`wherry operator init`](#wherry-operator-init), [`wherry operator check`](#wherry-operator-check), [`wherry operator view`](#wherry-operator-view), [`wherry operator list`](#wherry-operator-list), [`wherry operator show`](#wherry-operator-show), [`wherry operator apply`](#wherry-operator-apply), [`wherry operator add`](#wherry-operator-add), [`wherry operator remove`](#wherry-operator-remove), [`wherry operator allow`](#wherry-operator-allow), [`wherry operator deny`](#wherry-operator-deny), [`wherry operator suspend`](#wherry-operator-suspend), [`wherry operator resume`](#wherry-operator-resume), [`wherry operator rotate`](#wherry-operator-rotate), [`wherry operator approve`](#wherry-operator-approve), [`wherry operator reject`](#wherry-operator-reject), [`wherry operator revoke`](#wherry-operator-revoke), [`wherry operator storage`](#wherry-operator-storage) |
| Receiver | [`wherry receiver run`](#wherry-receiver-run), [`wherry receiver rotate`](#wherry-receiver-rotate) |
| Host user | [`wherry host init`](#wherry-host-init), [`wherry host rotate`](#wherry-host-rotate), [`wherry host receivers`](#wherry-host-receivers), [`wherry host mcp`](#wherry-host-mcp), [`wherry host submit`](#wherry-host-submit), [`wherry host result`](#wherry-host-result-run-id), [`wherry host status`](#wherry-host-status-run-id), [`wherry host events`](#wherry-host-events-run-id), [`wherry host logs`](#wherry-host-logs-run-id), [`wherry host cancel`](#wherry-host-cancel-run-id) |
| Development | [Development commands](commands-dev.md) |
| None | [`wherry version`](#wherry-version) |

`wherry submit`, `result`, `status`, `events`, `logs` and `cancel` are
[shortcuts](#shortcuts) for the `wherry host` commands of the same name.
`wherry --help` and `wherry -h` print the tree and list the shortcuts.
`-h` after `wherry operator`, `wherry host` or a command prints its usage on standard error and exits with status 0.
Every command is its role word then a verb, one level deep; every flag has a
long form, `--name`, and the operator's resources are flags
([Operator commands](#operator-commands)).

## Conventions

- The [MCP tools](mcp.md)' results are the machine interface, and their
  shape freezes at 1.0. The CLI's text output may change. `wherry host receivers
  --format json` prints the result the MCP `receivers` tool returns.
- `wherry operator`, `wherry receiver` and `wherry version` read no client
  configuration. Every `wherry host` command reads it first, and every one except `host mcp`
  then connects to Kafka.
- Nine flags also take a one-letter alias, which means the same flag on every
  command that takes it: `-F, --format`, `-c, --config-file` (host and
  receiver commands), `-d, --dir` (operator commands), `-f, --follow`
  (`host logs`), and on `host submit` `-w, --wait`, `-p, --prompt`,
  `-l, --selector`, `-a, --agent` and `-m, --model`. Every other flag is long
  only; `-h` is help.
- `-F, --format json|yaml` prints a command's result as one JSON object, or
  the same object as YAML, on standard output. Each command lists the
  object's members in a table. Any other value exits with
  status 2. Under `--format`, a failed command prints its error on standard
  error as an object, `{"error": "<text>"}` with `next` when the text
  form gives it. The command keeps its exit status. An error in the flags
  themselves prints the usage text. Every `wherry operator` command but
  `view` takes it. Operator JSON is unstable: its fields may change in any
  release. `host mcp`, `host logs`, `receiver run`,
  `operator view` and `dev` take no `--format`.
- Every `wherry host` command takes `--config-file <file>`. Without it, the
  command reads the file `WHERRY_CONFIG` names, else `config.yaml` in
  `$XDG_CONFIG_HOME/wherry/`, by default `~/.config/wherry/`
  ([paths](configuration-host.md#client-configuration)).
  A leading `~/` is expanded.
- A command's flags may come before or after its `<run-id>`.
- A failed command exits with status 1. `result`, and `submit --wait`, have
  their own [exit codes](#exit-codes).
- Durations use Go syntax, such as `90s`, `45m` or `720h`, and must be
  positive. [`remove`](#wherry-operator-remove) gives the rules for
  `--timeout`.
- `cancel`, `result`, `status`, `events` and `logs` print
  `Warning: skipped N unverifiable records` on standard error when N records
  of the run fail verification.
- Standard output carries a command's result and standard error its
  errors and diagnostics, so `wherry result <id> >/dev/null` keeps only the
  diagnostics and the exit status.
- `result` and `status` print each redaction marker of a run this host
  submitted as `[redacted:<name>]`, naming the credential or S3 object,
  and `Warning: <name> redacted N times` on standard error for each name whose
  markers they printed. A host maps a marker with the run's redaction key
  in `state_dir`, and prints a marker as it is when the run's record holds
  no 32-byte key.

### Output

Without `--format`, a command prints its result in these forms:

| Form | Stream | Shape |
| --- | --- | --- |
| action line | standard output | the object's identity as `key=value` pairs, then the verb, such as `created` |
| result line | standard output | `<key>: <value>` under an action line, indented two spaces |
| `next:`, `alt:` | as the line they follow | `next: <command>`, a command to run next, or `alt: <command>`, one to run instead, indented two spaces under an action line, `Warning:` or `Error:`; `(on the <where>)` follows a command that runs elsewhere |
| `Warning:` | standard error | `Warning: <fact>`; the command goes on |
| `Error:` | standard error | `Error: <error>`; the command exits non-zero |
| Key/Value | standard output | rows under `Key` and `Value` headers and their rule; a multi-line value is the last row |
| table | standard output | rows under upper-case headers in aligned columns, `-` for an empty cell and a list in a cell comma-separated; with no rows, nothing on standard output and `No <kinds>`, such as `No receivers`, on standard error |

An action line with a result line and a `next:` line:

```text
tenant=ben host=work created
  bundle: bundles/hosts/ben/work.bundle
  next: wherry host init work.bundle (on the host)
```

A warning with a `next:` line:

```text
Warning: no custodian yet
  next: wherry operator approve r1
```

A Key/Value block:

```text
Key      Value
---      -----
run      run-a
state    task_state_working
message  line one
line two
```

A table:

```text
TENANT  POOLS        HOSTS
ben     acme-agents  mbp,work
carol   -            -
```

### Names

Tenant, host, receiver, pool, plugin profile, agent and credential names, and plugins, match
`[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?`: 1 to 32 lowercase letters, digits and
hyphens, starting and ending with a letter or digit. Names contain no `.`,
so every principal, topic, group and transactional ID built from them parses
back to one set of names.

Run IDs match `[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?`. The client generates
`run-` followed by 32 hex digits.

A key ID is the RFC 7638 SHA-256 thumbprint of the public key's JWK,
unpadded base64url.

wherry's own key files, the host key, `signing.key` and their `.next`
files, are private JWKs (RFC 7517) with mode 0600.

### Labels

A label key is a name, or a prefix, `/` and a name:

- The name is 1 to 63 characters, letters, digits, `-`, `_` and `.`,
  starting and ending with a letter or digit.
- The prefix is a DNS subdomain of at most 253 characters: lowercase
  labels of letters, digits and `-`, joined by `.`.
- The prefix `wherry.io`, and any prefix ending in `.wherry.io`, is
  reserved.

A label value follows the name rule, so it is never empty.

### Selectors

A selector is a list of requirements, each naming one key once.

| Operator | Values | Holds when the label |
| --- | --- | --- |
| `In` | one or more | is present with one of the values |
| `NotIn` | one or more | is absent, or has none of the values |
| `Exists` | none | is present |
| `DoesNotExist` | none | is absent |

Values within a requirement are unique. An empty selector accepts every
plugin profile. Every label is part of a profile's
[signature](concepts.md#placement), so a selector may name any key.

On the command line a selector is comma-separated:

| Term | Requirement |
| --- | --- |
| `key=v1\|v2` | `In` |
| `key!=v1\|v2` | `NotIn` |
| `key` | `Exists` |
| `!key` | `DoesNotExist` |

## Operator commands

Every `wherry operator` command works in a working directory, one per
installation: `--dir <dir>`, the current directory by default. `operator init`
writes its `operator.yaml`; every other command reads it and connects as
`wherry.operator` alone, with the password in its `password_file`. A missing
`operator.yaml` fails with `<dir>/operator.yaml does not exist; run wherry
operator init`. [Working directory](configuration-operator.md#operator-working-directory)
lists what the directory holds.

Every operator command is `wherry operator <verb>`, one level deep, with the
object it acts on as a resource flag: `--pool <pool>`, `--receiver <receiver>`,
`--tenant <tenant>`, or `--tenant <tenant> --host <host>` for a host of that
tenant. The verbs are `init`, `check`, `view`, `list`, `show`, `apply`, `add`,
`remove`, `allow`, `deny`, `suspend`, `resume`, `rotate`, `approve`, `reject`,
`revoke` and `storage`. Resources are flags because a verb spans kinds: `apply` takes a
pool or a receiver, `remove` a tenant, a host or a receiver. A verb whose
operand is only ever one kind takes it positionally, as `list tenants`,
`approve <id>`, `host init <bundle>` and `result <run-id>` do. A missing, extra, mixed, repeated or
empty resource flag fails with the verb's usage, which lists its accepted
forms. Each form takes the options its section states and no other; one it
does not take fails with `unknown option --<name>`.

`wherry operator` writes every `wherry.operator` record as
`wherry.operator`, creating `wherry.operator` first if it is missing.
`apply --dry-run` creates nothing, and reads a missing
`wherry.operator` as holding no records. Options parse as Go flags,
in the forms `--name value`, `--name=value` and `-name value`, and the last of
a repeated option other than a resource flag wins. Options other than `--dry-run`, `--force`, `--all`
and `--storage` take a value, and options can appear anywhere after `operator`. An option without a
value fails with `flag needs an argument: -<name>`, or with the verb's usage when it is a resource flag, one no operator command
takes with `flag provided but not defined: -<name>`, and one the command does
not take with `unknown option --<name>`. `--suspect-key` is given once per key;
any other repeated option takes its last value.

Every operator command other than `init`, `check`, `view`, `show`, `list`
and a `--dry-run` ends by converging Kafka on `wherry.operator`. A pass reads
`wherry.operator` to its end and creates every ACL those records call for. It
re-reads them and fails with `ACL plan incomplete` when one is missing. It
deletes every other grant of a host or receiver principal on wherry's topics,
groups and transactional IDs, which takes back a suspended pool's hosts'
`WRITE` on its task-topic prefix. It deletes the SCRAM credential of each host and
receiver whose membership ended. When `wherry.operator` grows during a pass,
the command makes another, and after 5 such passes it fails with
`wherry.operator moved during each of 5 convergence passes`. Once a command
has written a record, it converges on every return, failed or not.
[Concurrent operator commands](operations-operator.md#concurrent-operator-commands)
states what this guarantees.

A recorded profile's signature topic exists before its record. A topic
missing afterwards was deleted outside wherry: `operator check` names it, and
applying the pool's file with the same terms recreates it before its no-update
path. A receiver never creates a topic.

`apply --pool <file>` and `apply --receiver <file>` read the object's file or
directory. `<file>` is relative to the current directory, whatever `--dir` gives.
The top-level `name` in `<file>`, or in its `pool.yaml` or `receiver.yaml`, is
the object's identity. Existing paths apply without a prompt. A directory selects the directory form of the
[pool terms](configuration-operator.md#pool-terms) or
[receiver configuration](configuration-receiver.md#receiver-configuration).
For a missing `<file>` ending in `.yaml`, when standard input and standard error
are terminals and `TERM` is not `dumb`, the command asks for the name first,
then the object's other choices, writes `<file>`, and applies it; a refused apply
leaves the file to correct and apply again. Without a terminal it refuses,
naming the fields the file must give. A missing path with any other ending is
refused as a file path; when the old name-shaped form has a matching kept file,
the error names it. `--dry-run` writes nothing to the working directory and
never prompts, and it creates no bundle directory. The pool and receiver object questions show one
question per page under headings, with each answer collapsing to one line.
Ctrl-C during those questions writes nothing.

`add --host`, `revoke` and `apply --receiver` write bundles under the working directory's
`bundles/`: `bundles/hosts/<tenant>/<host>.bundle` and
`bundles/receivers/<receiver>.bundle`, mode 0600, in directories mode 0700. A
bundle holds the broker address, the principal and its password; its holder
trusts the broker's certificate through its machine's trust store
([Broker and S3 trust](security.md#broker-and-s3-trust)). A host bundle also
holds its enrolment ID as `enrolment`, new at each `add --host` and `revoke`,
and the tenant's S3 key pair as `storage` once
[`storage`](#wherry-operator-storage) recorded it; a
receiver bundle holds neither. Each command that writes or rewrites a bundle
prints its path and the next step:
`wherry host init <file>` for a host, and the platform's bundle step for a receiver.
`add --host` refuses a host that exists with `tenant=<tenant> host=<host> exists`, and a host whose removal
has not finished with `host is being removed; run remove --host again`;
[`revoke`](#wherry-operator-revoke) gives an existing host a new password and
bundle. `apply --receiver` of a receiver that exists
updates its configuration, and replaces its bundle only when the broker
address changed, keeping the password; `rotate --storage` does
the same for a host's bundle, the storage keys included. `add --host` and
`apply --receiver` of a new receiver never replace a bundle: before they change
anything in Kafka they create the bundle file, failing when a file is there,
and write the bundle into it at the end. A
command that fails leaves no bundle and no temporary file of its own, or, when
it cannot remove one, fails naming it.

`apply --receiver <file> --force` reads the receiver's name and broker from
`<file>`, then reissues the identity of that existing receiver: a new SCRAM
password and a new bundle, written to a temporary file that is then renamed
over the bundle. It reads and applies no other field and appends no record. A
missing `<file>` is refused without prompting. Kafka holds one SCRAM credential per
user, so the old password stops working at once, and the receiver is
offline until its new bundle is in place. Use it to rotate a receiver's password, replace
a lost bundle or change its broker address. When writing, closing or
renaming the new bundle fails after the password changed, the command removes
its temporary file, leaves the old bundle, and fails saying that the old
bundle no longer works and that running it again with `--force` writes a new
one.

### `wherry operator init`

```sh
wherry operator init [--dir <dir>] [--broker <addr>] \
  [--super-user <name> --super-user-password @<file>|@-] \
  [--super-user-mechanism SCRAM-SHA-512|SCRAM-SHA-256] \
  [--ca-cert <pem>|@<file>|@-]
```

`operator init` delegates provisioning from the Kafka super user to `wherry.operator`.
It also creates `wherry.traces` and the trace topic of every live tenant where
missing and sets their configuration, so a re-run on an install that predates
them gives it every one.
It creates `wherry.requests`, the topic hosts write their
[credential requests](#wherry-operator-approve) to, where missing, with one
partition, `cleanup.policy=delete`, `message.timestamp.type=LogAppendTime`,
`retention.ms=-1`, `segment.ms=86400000` and `max.message.bytes=65536`.
When standard input and standard error are terminals and `TERM` is not
`dumb`, you answer each question the flags do not give under a Broker heading.
You see one question per page.
Enter the broker address.
An address without a port uses the Kafka client's default port, 9092
([`kgo.SeedBrokers`](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#SeedBrokers)).
Enter the super user's name.
Enter the super user's password. The prompt masks it, never prints it back,
and takes it as typed: leading and trailing spaces are part of the password,
and only a trailing CR or LF is trimmed, as from a file.
Press Ctrl-C to stop before any files are written.
If stderr is redirected, or prompts are otherwise unavailable, give every
required flag.
Missing flags are named in the error:
`operator init has no terminal to prompt on; give --broker, --super-user, --super-user-password`.

`--super-user-password` takes `@<file>`, the file holding the password, or
`@-` to read it from standard input, for example piped from a password
manager, as every flag that takes a value reads them. The password as the
flag's own text is refused, since a command line is visible to the other
users of the machine: `--super-user-password takes @<file> or @-; a password
on the command line is visible to other users`. `@-` is refused when
standard input is a terminal; there the prompt is the route. Errors about
`@-` say standard input and never treat it as a path. The password is
written nowhere, whichever way it arrives.

`--ca-cert` gives a CA the machine's trust store lacks, which the super-user
dial and every later command verify the broker against: the PEM text, `@<file>`
for a file's contents or `@-` for standard input, as every flag that takes a
value reads it. An empty value, and a value from which Go reads no
certificate, a bare path among them, are refused, and `--super-user-password
@-` and `--ca-cert @-` cannot both read standard input. The value goes into
`operator.yaml` as `ca_cert`, with every CR removed, so `"$(cat ca.pem)"` of
a CRLF file reads as the file does, and the file is read back before success
is reported ([Broker and S3 trust](security.md#broker-and-s3-trust)). Without
`--ca-cert`, a re-run keeps the `ca_cert` the existing `operator.yaml` holds,
dials through it and writes it back, as `host init` keeps one.

The super user logs in with SCRAM-SHA-512 unless `--super-user-mechanism SCRAM-SHA-256` says its credential is
SCRAM-SHA-256; the mechanism is never prompted for, and any other value is refused before a prompt. Kafka answers a
wrong password and a missing credential for the mechanism alike, so a refused login names the super user, the
mechanism and the flag. Every principal wherry issues, `wherry.operator` included, uses SCRAM-SHA-512.

It creates the working directory with mode 0755 when it is missing.
Connected as the super user, once, it:

1. writes a new random password for `wherry.operator` to a temporary file,
   mode 0600, in the working directory;
2. grants `wherry.operator` the [operator ACLs](security.md#the-operator-principal);
3. creates `wherry.operator` if it is missing;
4. sets the new password on `wherry.operator`, creating the principal or
   replacing its password;
5. renames the temporary file over `operator.password`.

It then writes `operator.yaml`: `broker`, `password_file: operator.password` and
`ca_cert` when `--ca-cert` was given, and appends `operator.password`, `operator.lock`, `bundles/` and `storage/` to
`.gitignore`, creating it if absent and adding only lines it lacks. It closes the super-user connection;
nothing it writes names the super user, which no later command uses. It ends
by printing its action line on standard output, `configured` instead of
`created` when `operator.password` was already there:

```text
principal=wherry.operator created
  password_file: <dir>/operator.password
```

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `principal` | string | `wherry.operator` |
| `password_file` | string | the password file's path |
| `action` | string | `created` or `configured` |

Running `init` again rotates `wherry.operator`'s password: Kafka holds one
SCRAM credential per user and mechanism, so commands still running with the old password
fail. A failure between steps 4 and 5 leaves `operator.password` holding the
old password; running `init` again recovers. `init` always takes the super
user from its flags or prompts, never from `operator.yaml`.

### `wherry operator check`

```sh
wherry operator check
```

Loads `wherry.operator` and checks, in order:

- that no two names collide;
- every receiver configuration against its pool's terms;
- that every pool's [records still fit the broker](configuration-operator.md#record-limit);
- that every profile of each receiver whose membership has not ended has its
  signature topic, naming the receiver, the profile and the topic, and that
  `apply --pool` of the pool with the same terms creates it;
- topic retention and timestamp type against the [bounds](design.md#topics-1):
  `retention.ms=-1` on `wherry.operator` and every host and receiver key
  topic, and `message.timestamp.type=LogAppendTime` on every topic under each
  pool's task-topic prefix and its events topic;
- that every task topic under each pool's prefix and its events topic have
  `cleanup.policy=delete`, `retention.bytes=-1` and `segment.ms=3600000`;
- that each pool's snapshot topic, `wherry.pool.<pool>.custodian`, has
  `cleanup.policy=compact`, `message.timestamp.type=LogAppendTime` and
  `retention.ms=-1`;
- that each pool's receivers topic, `wherry.pool.<pool>.receivers`, has
  `cleanup.policy=compact,delete`, `message.timestamp.type=LogAppendTime`,
  `retention.ms=604800000`, `segment.ms=3600000` and
  `max.compaction.lag.ms=3600000`;
- that each pool's task, events, snapshot and receivers topics have one
  partition;
- that each pool's task topics keep records at least `start_by_limit` plus
  six hours plus one day, its events topic and each live receiver's progress
  topic at least as long as the greatest of them, `-1` when one is `-1`, and
  each entitled tenant's feed and transcript topic at least `start_by_limit`
  plus six hours;
- that `wherry.requests` has the configuration
  [`operator init`](#wherry-operator-init) gives it, naming the setting, its
  value and the value it wants;
- that every tenant feed and transcript topic has a `max.message.bytes` of at
  least 2 MiB;
- that `wherry.traces` and every live tenant's trace topic exist with one
  partition, `cleanup.policy=delete`, `message.timestamp.type=LogAppendTime`,
  `retention.ms=604800000` and `max.message.bytes=1048576`, naming
  `operator init`, which creates and sets them;
- that every ACL the state calls for is present, the prefixed task-topic
  grants of hosts and receivers included, with `wherry.operator`'s own
  [grants](security.md#the-operator-principal).

It fails naming the first check that does not pass. Once every check passes,
it lists what removal left on the broker as a table on standard output, one
row per topic, an owner column it does not have printing `-`, and exits 0:

```text
TOPIC                TENANT  HOST  RECEIVER  POOL  OFFSETS  HOLDS KEYS
wherry.host.ben.old  ben     old   -         -     2        false
wherry.receiver.r9   -       -     r9        -     0        true
```

It then prints a `Warning:` line on standard error for each live host that
has no credential ID, which a host enrolled before host credential rotation
has until it is [revoked](#wherry-operator-revoke) and enrolled again, or that
still logs in with its enrolment password, which `host init` replaces by
filing a [request](#wherry-operator-approve):

```text
Warning: tenant=<tenant> host=<host> has no credential ID
  next: wherry operator revoke --tenant <tenant> --host <host>
Warning: tenant=<tenant> host=<host> is on its enrolment password
  next: wherry operator list requests
```

With neither, it prints `check: ok`. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `ok` | boolean | false only when a host has a credential problem |
| `credentials` | array of objects | one `{tenant, host, credential}` per host with a credential problem, `credential` being `none` or `enrolment` |
| `leftovers` | array of objects | one `{topic, tenant, host, receiver, pool, offsets, holds_keys}` per topic, an owner member omitted when it has none, `offsets` an integer and `holds_keys` a boolean |

The topics are, in this order: an ended tenant's `wherry.tenant.<tenant>`,
`wherry.tenant.<tenant>.transcript`, `wherry.traces.<tenant>` and each of its
`wherry.host.<tenant>.<host>`; an ended host of a live tenant's
`wherry.host.<tenant>.<host>`; an ended receiver's
`wherry.receiver.<receiver>` and `wherry.receiver.<receiver>.progress`; then
each pool's signature task topics that no profile of a receiver whose
membership has not ended records. A relabelled or removed profile, an ended
receiver or a failed apply can leave one of these pool topics without a
current receiver. `OFFSETS` is the end offset less the start offset summed over the
topic's partitions, an upper bound on the records retained: transaction
markers and compacted records take offsets too. An ended receiver's key
topic is still read, by readers verifying its pool's records against it:
`HOLDS KEYS` is `true`. A topic with only its pool column set is a pool's
topic no receiver records. A topic deleted outside wherry is not listed; a
pool's custodian, receivers and events topics and `wherry.traces` are shared
and never listed. It deletes nothing:
[Check a deployment](operations-operator.md#check-a-deployment) says what may
be deleted. It does not report ACLs beyond those, and does not check a plugin
profile's plugin or `config` section.

### `wherry operator view`

```sh
wherry operator view [--dir <dir>] [--window 24h] [--port <n>] [--external-url <url>]
```

Rebuilds a model of the cluster from the records of the last `--window`, 24 hours by default, tails them, and serves
it read-only on `127.0.0.1`, on `--port` or a free port, until Ctrl-C: JSON endpoints, a Server-Sent Events stream
and the page, a map of the cluster with a drawer per node and run. It prints the address to open on standard output,
with a token in the URL fragment that the page exchanges once for a session cookie, and the rebuild's run count and
time on standard error. `--external-url` names the https or http origin a reverse proxy serves the view at, whose
`Host` and `Origin` are then accepted and whose scheme makes the cookie `Secure`; a URL with a path is refused. The
view never produces to Kafka. [Operator view](operator-view.md) describes the model, its bounds, freshness, the API
and running it behind a proxy.

### `wherry operator list`

```sh
wherry operator list tenants
wherry operator list pools
wherry operator list receivers
wherry operator list hosts [--tenant <tenant>]
wherry operator list requests
```

Lists what `wherry.operator` records, as a table in deterministic name
order, and changes nothing. `list
tenants` prints each live tenant with the pools it is entitled to and its live
hosts, a list in a cell comma-separated:

```text
TENANT  POOLS        HOSTS
acme    acme-agents  laptop,mbp
```

`list hosts` prints the tenant and host of each live host;
`--tenant <tenant>` restricts it to that tenant and drops the tenant column, and
refuses a tenant that is absent or has ended with `no tenant by that name`.
`list pools` prints each pool, suspended pools included. `list
receivers` prints each live receiver and its pool. A host or
receiver is live until its removal starts: revoking and ended ones are
omitted from every form, as are ended tenants.

`--format json` prints each form as one object keyed by its plural, an empty
list as `[]`:

| Member | Type | Description |
| --- | --- | --- |
| `tenants` | array of objects | `list tenants`: one `{tenant, pools, hosts}` per tenant, `pools` and `hosts` arrays of strings |
| `hosts` | array of objects | `list hosts`: one `{tenant, host}` per host |
| `pools` | array of objects | `list pools`: one `{pool}` per pool |
| `receivers` | array of objects | `list receivers`: one `{receiver, pool}` per receiver |

`list requests` reads `wherry.requests` as well, and prints one row per
[credential request](#wherry-operator-approve) it holds, sorted by tenant,
host and ID:

```text
REQUEST                           TENANT  HOST  KIND           STATE
3f9c0a1e7b5d4c2a9e8f6b1d0c7a5e3f  acme    mbp   scram-sha-512  pending
```

| State | The request |
| --- | --- |
| `pending` | waits for `approve` or `reject` |
| `approving` | has an approval that began and has not finished; the next `approve` finishes it |
| `approved` | was approved; the host uses its password from its next command |
| `rejected` | was rejected |
| `expired` | was not decided within 7 days of the first copy under the host's current key; the next `approve` records it expired |
| `void` | had an approval that `revoke` or `remove --host` closed |
| `stale` | names a credential ID that is no longer the host's, so it can never be approved |
| `conflict` | was sent with two different payloads under one ID, and is not approved |
| `bad-kind` | asks for a kind of credential this release does not issue; it expires, or `reject` decides it |
| `host-ended` | belongs to a host that is removed or being removed |

A pass deletes the requests it decided when it ends, so a decided request is
listed only until then, and again if a copy of it is sent later. A
`Warning: <n> requests have a bad signature` line on standard error, printed
when there are any, counts the records dropped because they do not decode,
their signature does not verify against the current key of the host they
name, or they name another host than the one that signed them; such a record
has no request to be listed under. The warnings for live hosts with no
credential ID or on their enrolment password follow, as
[`operator check`](#wherry-operator-check) prints them. `list requests` takes
no lock and changes nothing. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `requests` | array of objects | one `{request, tenant, host, kind, state}` per request |
| `bad_signature` | integer | the records dropped for a bad signature |
| `credentials` | array of objects | as [`check`](#wherry-operator-check) gives them |

### `wherry operator show`

```sh
wherry operator show --receiver <receiver>
```

Prints the receiver's liveness and recorded configuration as YAML: `status`,
then `last_advertised` when it has advertised, then `plugin_sha256`, the SHA-256 pinned for each plugin type, then
`profiles`, each plugin profile resolved, in recorded order, with its
`name`, `plugin`, `agent`, `replicas` when above 1, `labels` and merged `config`, in that order
([Plugin profile merge](configuration-receiver.md#plugin-profile-merge)),
its `signature`, the agent and every label, double-quoted with each line
feed shown as `\n`, and the signature's task `topic`:

```yaml
status: live
last_advertised: 2026-11-20T09:41:07.312Z
plugin_sha256:
    nomad: 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
profiles:
    - name: claude
      plugin: nomad
      agent: claude
      labels:
        platform: nomad
      config:
        address: https://nomad.example.com:4646
        credential: nomad-token
        runtime:
            config:
                image: registry.example.com/claude-agent:1.0
            driver: docker
      signature: "claude\nplatform=nomad\n"
      topic: wherry.pool.acme-agents.tasks.claude.ef900330120d94dc0ea8292aaff80030aa744d924e6723016308bd36255e19a4
```

A `credential` key shows the credential's name, which is all the record
holds; neither `show` nor `--dry-run` prints a credential value. `--format
yaml` prints the same document, and `--format json` the same fields as JSON.

`status` is what [`wherry host receivers`](#wherry-host-receivers) reports
for the receiver, read the same way: the operator reads the pool's receivers
topic and verifies each advertisement against the receiver's key topic.
The receiver is `live` when its latest authorised advertisement is dated
within 120 seconds of now, either side; `stale` when it is dated beyond that,
in the past or the future; `silent` when it has none; and `ended` once
revoked. `last_advertised` is that advertisement's time, in UTC, and is
absent for a silent or ended receiver. The latest advertisement is the one
with the latest date, so one dated ahead counts until that time passes. A
`--dry-run` of `apply --receiver` prints no status: the record it would hold
has no receiver to be live.

### `wherry operator apply`

```sh
wherry operator apply --pool <file> [--dry-run]
wherry operator apply --receiver <file> [--dry-run]
wherry operator apply --receiver <file> --force
```

`apply` creates or updates the object named in the file its resource flag
takes, and `--receiver <file> --force` reissues the receiver named in that file;
`--force` takes no `--dry-run`.

#### `apply --pool <file>`

Creates the pool, or records new terms for it, from the
[pool terms](configuration-operator.md#pool-terms) at `<file>`. The file's
top-level `name` names the pool. An agent named by a
[credential catalog id](configuration-operator.md#catalog-agents) gets the
model credentials its entry derives, before any it lists; the terms recorded
are the expanded ones. The [guided path](#operator-commands) asks for the
pool's name, then the agents one at a time, each one's models and credentials, then the default agent
from the entered names. After a catalog agent's name it prints the credentials
the catalog derives and asks only for further ones. Each credential asks for its name, delivery as an
environment variable or file, target, whether it is required, and an optional
description. The remaining questions are `producer_byte_rate` (default
1048576), `request_percentage` (default 10) and `start_by_limit` (default
`72h0m0s`). You correct a refused value in place. Quotas must be positive and the
start-by limit must be non-negative; apply enforces the tenant-feed retention
and storage bounds.

With no pool of that name, it records the terms, creates the pool's events,
snapshot and receivers topics, and sets the configuration of its share group
and topics. A new pool has no receivers, so it creates no task topic:
`apply --receiver` creates the signature topics of a receiver's profiles.

| Resource | Settings |
| --- | --- |
| share group `p-<pool>` | `share.renew.acknowledge.enable=true`, `share.auto.offset.reset=earliest`, `share.isolation.level=read_committed`, `share.delivery.count.limit` from `delivery_limit` (default 5), `share.record.lock.duration.ms` from `lock_duration` (default `15s`) |
| every task topic under `wherry.pool.<pool>.tasks.` | `retention.ms` of `start_by_limit` plus six hours plus one day, unless it is already longer; `message.timestamp.type=LogAppendTime`, `cleanup.policy=delete`, `retention.bytes=-1`, `segment.ms=3600000` |
| events topic `wherry.pool.<pool>.events` | the greatest task topic's `retention.ms`, unless it is already longer; the task topics' other settings |
| snapshot topic `wherry.pool.<pool>.custodian` | `cleanup.policy=compact`, `message.timestamp.type=LogAppendTime`, `retention.ms=-1` |
| receivers topic `wherry.pool.<pool>.receivers` | `cleanup.policy=compact,delete`, `message.timestamp.type=LogAppendTime`, `retention.ms=604800000`, `segment.ms=3600000`, `max.compaction.lag.ms=3600000`, created when missing |
| progress topic of each live receiver in the pool | the greatest task topic's `retention.ms`, or the terms' with none, unless it is already longer, created when missing |
| feed and transcript topic of every tenant with a host or an entitlement | `max.message.bytes=2097152` (2 MiB), set before it measures the records |

It sets these on new and existing topics. [Topics](design.md#topics-1) gives
the reasons.

It refuses, before it reads the broker, terms whose agent credentials
break the [pool terms](configuration-operator.md#pool-terms) rules, a
catalog agent listing a credential the catalog derives for it, and a
`start_by_limit` above 29 days and 18 hours. For a pool with `storage` it
refuses a `start_by_limit` that with six hours and ten minutes added
exceeds 7 days, the longest an S3 SigV4 presigned URL lasts, with
`start_by_limit plus the 6h run cap and the 10m upload grace exceeds 7
days, the longest an S3 SigV4 presigned URL lasts`: a run's upload policy
lasts ten minutes past its `task_ended_by`. It
refuses a delivery limit above the lowest
`group.share.max.delivery.count.limit` across the brokers, and terms whose
[records do not fit the broker](configuration-operator.md#record-limit). Before it
records anything it refuses a `lock_duration` above the brokers'
`group.share.max.record.lock.duration.ms`, naming the field and the ceiling,
and a `start_by_limit` that with six hours added exceeds the `retention.ms`
of the feed or transcript topic of a tenant entitled to the pool. Before it
records the terms it refuses a pool name that is not valid and an existing
task or events topic with more than one partition. It creates and
configures the pool's receivers topic before it records the terms, so a
recorded pool always has one. It creates the other topics after it records
the terms, which is when it checks the pool's names against every other
recorded name. It fails when a topic configuration it
sets is not applied within 10 seconds, or when a describe of it still fails
then, naming the describe's error.

For a pool of that name, before it records the terms, it creates the
signature topic, under the new terms, of every recorded profile of each
receiver in the pool whose membership has not ended, with the task topics'
settings above, so a record never routes to a missing topic.

With a pool of that name and other terms, it records the new terms, makes
the checks and settings above, and sets the share group's `share.delivery.count.limit` and
`share.record.lock.duration.ms` from the new terms. It first checks the recorded
configuration of every receiver in the pool whose membership has not ended
against the new terms, as `apply --receiver` checks a new receiver, and refuses
the terms when a plugin profile no longer fits, naming each receiver, plugin
and profile and the reason. It sets the pool's topics before it records the terms, so a failure leaves the
old terms in force, and never lowers their `retention.ms`: runs submitted
under a longer `start_by_limit` keep their records. Receivers read the new terms from `wherry.operator`
every 15 seconds, without a restart; a slow or failed read delays the update. A lowered
`delivery_limit` applies to a task in flight at its next release.

With a pool of that name and the terms recorded, it completes the pool,
creating any missing topics, the missing signature topic of each recorded
profile of each receiver whose membership has not ended included, before its
no-update path, as after an `apply` that failed once it recorded them. When the
task topics'
[record limit](configuration-operator.md#record-limit) has changed since, it records
the terms again with the new limit.

It prints the pool's action line: `created` for a new pool, `configured`
for other terms and `unchanged` for the same terms. It prints `unchanged` also
when it only created missing topics. `file: <file>` follows when the guided
path wrote the file:

```text
pool=acme-agents created
  file: pools/acme-agents.yaml
```

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `pool` | string | the pool |
| `action` | string | `created`, `configured` or `unchanged` |
| `file` | string | the file the guided path wrote; omitted otherwise |
| `dry_run` | boolean | true with `--dry-run` |

With `--dry-run`, it makes the same checks, among them the stranded
receivers, the lock duration ceiling, the record limit and the partitions of
an existing task or events topic, prints the action it would take with
` (dry run)` after it, and creates and writes
nothing in Kafka; it measures a tenant topic below 2 MiB as `apply` would
set it. Terms it refuses fail in the same way with or without
`--dry-run`.

#### `apply --receiver <file>`

Reads the [receiver configuration](configuration-receiver.md#receiver-configuration)
from `<file>`, a directory or a single file, and validates it against the pool's
terms. Its top-level `name` names the receiver; its `pool` names the receiver's pool;
its `plugin_sha256` pins, for each plugin type, the SHA-256 of that type's
binary as lowercase hex: the line for the binary in the plugin release's
signed `checksums.txt` ([Install plugins](operations-receivers.md#install-plugins)).
Every plugin type in the configuration needs a pin, and a pin that is not 64
lowercase hex digits is an error; apply refuses such a file and records
nothing. Its `broker` is the address the receiver's bundle
names, the broker in `operator.yaml` when it is empty.

The [guided path](#operator-commands) asks, in order:

1. The receiver's name.
2. The pool, picked from the pools the operator has recorded, or another
   name. An existing receiver's pool is listed first and selected.
3. The plugin type, picked from `nomad` (selected), `kubernetes` and
   `systemd`, or another name.
4. The plugin's pin, 64 lowercase hex digits.
5. The plugin's `config` as a YAML flow mapping (default `{}`). A blank
   answer, `null` or `~` writes `config: {}`. A null at any depth, and a
   `credential` that is not a valid name, are refused.
6. One plugin profile at a time, at least one. Each asks for its agent,
   picked from the pool's recorded agents, or another name; the profile is
   named after its agent, and an agent that already has a profile is refused.
   It then asks for labels one at a time as `<key>=<value>`, a blank answer
   ending the list; a key the profile already has is refused.
7. The broker address the receiver connects to (default the operator's),
   checked as `operator init` checks its broker.

The guided path shows why it refuses a value on the same page, before it
writes the file; you correct the value and continue. Apply still checks the
written file, and a refused apply leaves it to correct.

Before recording, you provide the receiver's [local configuration](configuration-receiver.md#generate-or-provide-the-local-configuration).
wherry uses `<file>/config.yaml` when `<file>` is a directory and that file is present.
Otherwise it uses `receivers/<name>.config.yaml` in your working directory,
where `<name>` is the name read from the receiver file.
If absent, it asks in a terminal and writes that file with mode `0600`.
Without a terminal, it fails naming the file and its fields.
It checks each merged profile's credential source before provisioning.
A provided local configuration is never rewritten.
The action line names the file as `local_config: <path>` and its state as
`local_config_state: absent|written|present`; `absent` means the receiver runs
without one. A dry run prints neither.
An absent local file does not prevent a dry run.
With `--force`, it reissues the identity without reading local configuration.
The local configuration questions come after the receiver's file is written.
Ctrl-C or end of input there writes no local configuration and records no
receiver, but keeps the receiver's file.

With no receiver of that name, it records the configuration, creates the
receiver's principal, key topic and progress topic,
`wherry.receiver.<receiver>.progress`, and the signature topic of each of its
profiles under the pool's recorded terms, with the task topics'
[settings](#wherry-operator-apply), grants its ACLs, and writes its
bundle to `bundles/receivers/<receiver>.bundle`, printing the action line, the
bundle and the install guide whose bundle step installs it on the receiver's
platform before the receiver starts: the plugin type's,
`install-receiver-<type>`, when every profile names that one type and it has
a guide, else `install`:

```text
receiver=r1 created
  bundle: bundles/receivers/r1.bundle
  doc: https://benemon.github.io/wherry/install-receiver-nomad
  local_config: receivers/r1.config.yaml
  local_config_state: written
```

It creates every topic before it appends the record, so a create that fails leaves no record. The file must name a
`pool`. It creates the progress topic of every other live receiver in the
pool that lacks one, and sets the
[progress topic configuration](design.md#topics-1) on each existing one, never lowering its `retention.ms`.
The bundle holds the receiver's Kafka identity alone; the receiver's machine
trusts the broker's certificate through its trust store. The receiver's [local
configuration](configuration-receiver.md#receiver-local-configuration) gives the
sources of its [platform credentials](configuration-receiver.md#platform-credentials).
With `--dry-run`, it makes the same checks and prints each plugin profile as
the record would hold it, with the pins, in the format of `show`, as JSON under
`--format json`, and creates and writes nothing.

With a receiver of that name, it creates the signature topics of the new
configuration's profiles under the pool's recorded terms, then records the
new configuration in the receiver's pool. The file's `pool` may be empty and
otherwise must name that pool. Tasks on a signature the new configuration no
longer has wait unless another member shares it. The record holds only the pins the file gives, so give one for every
plugin type. The principal and password stay as they are. When the file's
broker address differs from the receiver's bundle in `bundles/receivers/`,
it rewrites the bundle with the new address and the same password, so a new
address reaches the receiver without a new password, and prints
`receiver=<receiver> configured` with `bundle: <bundle>`, `restart: true`
and the install guide: install the bundle on the platform and restart the
receiver. A changed configuration with the bundle current prints
`configured` alone, and a file that changes neither prints `unchanged`. Without that bundle it records nothing and fails, naming the
missing bundle and that `--force` gives the receiver a new password and
bundle; a kept bundle carrying the CA earlier operators wrote is refused
the same way, naming the key and `--force`, and one whose principal is
another receiver's is refused before anything is recorded or rewritten,
naming both principals.
When the receiver reads a record that differs
from the configuration it runs, it stops claiming, lets each run it holds
end and commit with no time limit, then exits, and its platform restarts it.
To apply a change at once, restart the receiver through its platform, as
with `kubectl rollout restart`, `nomad alloc restart` or `systemctl
restart`: it stops within its `drain_timeout` and its held runs are
released to other receivers.

With `--dry-run`, it reads and validates the configuration as it does to
record it, against the receiver's pool's terms, and prints the resolution
in the format of [`show`](#wherry-operator-show),
writing nothing. A configuration it refuses fails in the same way
with or without `--dry-run`.

With `--force`, it [reissues](#operator-commands) an existing receiver's
identity and writes its new bundle, naming the broker of the file at
`<file>` when it names one, else that of the receiver's existing bundle, else
that of `operator.yaml`, and prints `receiver=<receiver> reissued` with the
bundle, `restart: true` and the install guide. It reads only the file's
`name` and `broker`, does not change the receiver's configuration record, and
takes no `--dry-run`.

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `receiver` | string | the receiver |
| `action` | string | `created`, `configured`, `unchanged` or `reissued` |
| `bundle` | string | the bundle written; omitted when none was |
| `restart` | boolean | true when the receiver must restart on the bundle |
| `doc` | string | the receiver page for its platform |
| `local_config` | string | the receiver's local configuration file; omitted with `--force` |
| `local_config_state` | string | the local configuration's state; omitted with `--force` |

### `wherry operator add`

```sh
wherry operator add --tenant <tenant>
wherry operator add --tenant <tenant> --host <host>
```

`add` records a new tenant, or a new host of a live tenant. Entitling the
tenant to a pool is [`allow`](#wherry-operator-allow): a tenant cannot be
added twice, so `add` does not take `--pool`.

#### `add --tenant <tenant>`

Records a new tenant and creates its feed and transcript topics at 2 MiB per record batch and its trace topic `wherry.traces.<tenant>` at 1 MiB ([Tracing](tracing.md#topics-and-grants)), and prints `tenant=<tenant> created`. Refuses a tenant that exists or has ended, with `tenant=<tenant> exists` or `tenant=<tenant> ended`: a tenant name can never return.

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `action` | string | `created` |

#### `add --tenant <tenant> --host <host>`

Records a host of an existing live tenant with a new enrolment ID, creates its principal and key topic, grants its ACLs,
applies its quotas, and writes its bundle to `bundles/hosts/<tenant>/<host>.bundle`, naming the broker in
`operator.yaml` and carrying the tenant's S3 key pair as `storage` when
[`storage`](#wherry-operator-storage) recorded one. It prints the action
line, the bundle's path and the command that installs it on the host:

```text
tenant=ben host=work created
  bundle: bundles/hosts/ben/work.bundle
  next: wherry host init work.bundle (on the host)
```

With `--format json`:

```json
{
  "tenant": "ben",
  "host": "work",
  "action": "created",
  "bundle": "bundles/hosts/ben/work.bundle",
  "next": [
    {
      "command": "wherry host init work.bundle",
      "where": "host"
    }
  ]
}
```

With `--format yaml`:

```yaml
tenant: ben
host: work
action: created
bundle: bundles/hosts/ben/work.bundle
next:
    - command: wherry host init work.bundle
      where: host
```

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `host` | string | the host |
| `action` | string | `created` |
| `bundle` | string | the bundle's path, under `--dir` when given |
| `next` | array of objects | `{command, where}`: `wherry host init <bundle>`, `where` omitted for a command that runs where `add` does |

A host that exists is refused with
`tenant=<tenant> host=<host> exists` and
`next: wherry operator revoke --tenant <tenant> --host <host>`, which under
`--format` is the error object on standard error.
It also refuses an existing bundle file, a
host whose removal has not finished with `host is being removed; run remove
--host again`, and a host whose membership ended. To give an existing host a
new password and bundle, or to repair a host add that failed after its record
was written, run [`revoke`](#wherry-operator-revoke). Host names are unique
within a tenant; hosts of the same name in other tenants have bundles of
their own. A storage keys file that cannot be read refuses the add before
anything changes in Kafka.

### `wherry operator remove`

```sh
wherry operator remove --tenant <tenant>
wherry operator remove --tenant <tenant> --host <host> [--timeout <duration>]
wherry operator remove --receiver <receiver> [--timeout <duration>]
```

`remove` ends the membership of the object its resource flag names:
[revocation](concepts.md#revocation) for a host or a receiver, and for a
tenant every entitlement, every host, then the tenant. `remove --host` and
`remove --tenant` hold the [operator lock](operations-operator.md#concurrent-operator-commands)
from before their first read to their exit, waits included; `remove --receiver`
takes no lock.

#### `remove --tenant <tenant>`

Ends every entitlement, deletes live hosts' quotas, revokes the tenant's hosts, then ends the tenant
and removes `bundles/hosts/<tenant>/`. Each host revocation waits for its broker-derived minimum;
removing a tenant with hosts takes time. Record appends and final convergences are sequential;
hosts' revocation steps 2-5 run in parallel. Re-run after failure to continue, including on a
revoking host. On an ended tenant, converges and retries bundle directory removal. Refuses an absent
tenant. Removal revokes access; retained data and receiver grants remain. There is no `--timeout`
option on tenant removal. It prints `tenant=<tenant> removed`. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `action` | string | `removed` |

Tenant command states:

| Command | Absent tenant | Live tenant | Ended tenant |
| --- | --- | --- | --- |
| `add --tenant` | Create | Refuse: exists | Refuse: final |
| `allow` | Refuse; use `add --tenant` | Add or converge and apply quotas when already entitled | Refuse |
| `deny` | Refuse | End or converge and apply quotas when not entitled | Refuse |
| `storage` | Refuse | Record the pair in the working directory | Refuse |
| `add --host` | Refuse | Add; refuse live, revoking or ended hosts | Refuse |
| `revoke` | Refuse | Give a live host a new password and bundle; refuse revoking or ended hosts | Refuse |
| `rotate --storage` | Refuse | Rewrite a live host's kept bundle; refuse revoking or ended hosts | Refuse |
| `remove --host` | Refuse | Revoke; retry from its record; converge when already ended | Refuse |
| `remove --tenant` | Refuse | End entitlements, revoke hosts, end tenant, remove bundles | Converge and retry bundle removal |

#### `remove --tenant <tenant> --host <host>`

Runs the [revocation](concepts.md#revocation) steps for the host, as
[`remove --receiver`](#wherry-operator-remove) does for a
receiver, and once they are complete deletes the host's bundle,
`bundles/hosts/<tenant>/<host>.bundle`. Its first step closes, void, an approval
of the host's [credential request](#wherry-operator-approve) that an `approve`
left unfinished; it does not wait for one.

#### `remove --receiver <receiver>`

Runs the [revocation](concepts.md#revocation) steps. It prints each step on
standard error as it completes, and step 5 as its wait starts, with the time
the wait ends in UTC, then the action line on standard output:

```text
[1/6] revocation recorded, password rotated
[2/6] grants removed
[3/6] brokers probed
[4/6] credential deleted
[5/6] waiting until 2026-12-01T16:20:00Z
[6/6] membership ended
receiver=r1 removed
```

`remove --host` prints the same, its action line
`tenant=<tenant> host=<host> removed`. A rerun once the membership has ended prints
`[6/6] membership ended (done)`. It stops at the first incomplete step and
fails with that step, `Error: [<n>/6] <name>: <cause>`. Under `--format`
the progress lines still print on standard error. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant`, `host` | string | the host's identity; omitted for a receiver |
| `receiver` | string | the receiver; omitted for a host |
| `action` | string | `removed` |
| `steps` | array of objects | one `{step, name, complete, until}` per step, `step` an integer, `complete` a boolean and `until` the end of step 5's wait, on step 5 only |

Once the revocation is complete, it deletes the receiver's bundle,
`bundles/receivers/<receiver>.bundle`: its principal can never log in again.
An incomplete revocation keeps the bundle, and a rerun deletes it once it
finds the principal ended; a bundle already gone is no error. When the
deletion itself fails, the command fails naming the file, with the
revocation complete. The probe asks every
broker for the metadata of the principal's own key topic, and step 3
completes when every broker answers `TOPIC_AUTHORIZATION_FAILED`. While a
broker still authorises the principal, step 3 probes again every second for
up to 2 minutes, and retries a refused login within the same 2 minutes. It
fails at once when the probe returns any other error. Step 5 waits the largest of
`connections.max.reauth.ms`, `group.share.max.record.lock.duration.ms` and
`transaction.max.timeout.ms` across the brokers, and fails when one of them
is unbounded. `--timeout <duration>` lengthens that wait and cannot shorten it.
The command refuses a `--timeout` of zero or less before it revokes anything,
and step 1 refuses a duration below the minimum, naming it, before it
records anything.

### `wherry operator allow`

```sh
wherry operator allow --tenant <tenant> --pool <pool>
```

Entitles an existing live tenant to an existing pool and grants the tenant's hosts and the pool's receivers their ACLs, printing `tenant=<tenant> pool=<pool> allowed`. An ended entitlement can be added again. A live entitlement converges, applies quotas and prints `unchanged` in place of `allowed`, with exit status zero. It refuses when the pool's records do not fit the
[record limit](configuration-operator.md#record-limit) with the tenant's feed and
transcript topic counted, or when the `retention.ms` of either is below the
pool's `start_by_limit` plus six hours, and records nothing. It applies
each host's [quotas](configuration-operator.md#quotas). `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `pool` | string | the pool |
| `action` | string | `allowed` or `unchanged` |

### `wherry operator deny`

```sh
wherry operator deny --tenant <tenant> --pool <pool>
```

Ends the entitlement immediately and converges access grants. Recomputes each live host's minimum
quotas across its remaining pools, deleting quotas when none remain, and prints
`tenant=<tenant> pool=<pool> denied`. An absent or ended entitlement
converges and applies quotas again, prints `unchanged` in place of `denied`, and exits zero.
Both pool commands
refuse absent tenants (use `add --tenant`) and ended tenants. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `pool` | string | the pool |
| `action` | string | `denied` or `unchanged` |

### `wherry operator suspend`

```sh
wherry operator suspend --pool <pool>
```

Records a `suspend` record for the pool on `wherry.operator` and reconciles the
ACLs. A suspended pool's tenants' hosts hold no `WRITE` on its task-topic
prefix. The receivers keep `READ` on it, and every other ACL stays. A host refuses a
submission to the pool with `pool <pool> is suspended; submit again once it is
resumed` before it resolves any
credential or uploads any input. Receivers fetch nothing from the pool's
share group, so they claim no task. The key custodian refuses the open
request of a run whose job has not started with `pool suspended`; the
claimant publishes `released` and releases the task, which waits in the
queue. Open requests of runs adopting a started job are served. Runs
already holding a claim renew it and continue to their terminal status, and
their tasks are acknowledged as on an unsuspended pool. A suspension does
not stop a running job or take back the credentials it holds: rotating them
at their issuers does, and
[`wherry operator remove --receiver`](#wherry-operator-remove)
stops a receiver. A key custodian that drains while the pool is
suspended does not scan the task topics or re-key any task. It keeps its
pool keys to their deadlines and logs
`custodian: hand over to <receiver>: pool <pool> is suspended; its re-key scan waits for resume; keeping the pool keys to their deadlines`.
The key custodian keeps rotating.

The key custodian reads `wherry.operator` once at the start of each pass over
the open requests and decides every request of the pass by that read. A
pass begins once every attempt wrap of the previous pass committed. The
first pass that reads the `suspend` record republishes the custodian's
snapshot with `suspended_for` set to the record's `wherry.operator` offset,
before it decides any request. The command returns once the key custodian
has acknowledged: it waits up to 5 minutes for a snapshot whose
`suspended_for` is at or above its record's offset, writing
`waiting: key custodian, up to <duration>` to standard error every 10 seconds,
`<duration>` being the time left of the 5 minutes, then prints
`pool=<pool> suspended`. After that no new start opens. With no
acknowledgement it fails with
`pool <pool>'s suspend record is written at wherry.operator offset <offset>, but its key custodian did not acknowledge it within 5m0s; it is not yet in effect`.
When the pool has no snapshot it returns at once, printing
`pool=<pool> suspended` and then `Warning: no custodian yet` on standard
error: nothing opens until a custodian reads the record.
A custodian whose advertisement has gone stale is still awaited, since it can still open requests.
`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `pool` | string | the pool |
| `action` | string | `suspended`, or `resumed` for [`resume`](#wherry-operator-resume) |
| `warnings` | array of strings | each warning's text, `[]` with none |

### `wherry operator resume`

```sh
wherry operator resume --pool <pool>
```

Records a `resume` record for the pool on `wherry.operator` and reconciles the
ACLs, granting the hosts' `WRITE` on the task-topic prefix again. Receivers claim
from the pool again at their next refresh of `wherry.operator`. The key
custodian serves first starts from the pass that acknowledges the record
with `resumed_for` in its snapshot, and the command waits for that
acknowledgement as `suspend` does, printing `pool=<pool> resumed`, with
`Warning: no custodian yet` when the pool has none. `--format json` prints
what `suspend` does.

### `wherry operator rotate`

```sh
wherry operator rotate --pool <pool> [--suspect-key <kid>]...
wherry operator rotate --tenant <tenant> --host <host> --storage
```

`rotate` replaces a secret in use: a suspended pool's key, or with `--storage`
the S3 key pair in a host's kept bundle. An empty `--suspect-key` is refused.
A host's Kafka password is rotated from the host, with
[`host rotate --scram`](#wherry-host-rotate), and approved here with
[`approve`](#wherry-operator-approve).

#### `rotate --pool <pool>`

Refuses a pool that is not suspended with `pool <pool> is not suspended; run
wherry operator suspend --pool <pool> first`. Otherwise records a `rotate-key`
record for the pool on `wherry.operator`. The pool's key custodian publishes a
`rotation` snapshot with a new key on its first pass after it reads a
`rotate-key` record whose `wherry.operator` offset is above the `rotated_for`
its current snapshot carries, as at its daily rotation. A snapshot with a
new key carries as `rotated_for` the offset of the latest `rotate-key`
record its custodian read, and every later snapshot carries it on; append
times do not decide it. Hosts encrypt to the new key once they read that
snapshot.

The command waits up to 5 minutes for a snapshot whose `rotated_for` is at
or above its record's offset, writing `waiting: key custodian, up to <duration>`
to standard error every 10 seconds, `<duration>` being the time left of the 5
minutes. With none, it fails with
`pool <pool>'s key custodian published no snapshot rotated for the rotate-key request at wherry.operator offset <offset> within 5m0s; the request stands`.
It then lists the pool's task topics once, freezing that set as the report's
topics, captures each one's end offset, reads each as `wherry.operator`
through that offset, and lists every retained task record whose submit
wrap's `kid` is one of the suspect keys. The listing is an inventory of the
topics that existed when the scan started. Other topics may be created after
it. Without `--suspect-key` the suspect key is the key the current snapshot
names when the command starts; the command refuses when the pool has no
snapshot or its current snapshot does not verify. A task record is listed whether or not its
signature verifies. The output names runs, tenants and credentials, and
holds no credential value: the action line, the suspect keys and the oldest
retained task with its age, then a table of the tasks:

```text
pool=acme-agents rotated

Key              Value
---              -----
suspect_keys     k1
oldest_task      2026-10-30T10:00:00Z
oldest_task_age  50h0m0s

RUN    TENANT  KEY_ID  CREDENTIALS  APPENDED
run-a  acme    k1      a,b          2026-10-30T10:02:00Z
```

`oldest_task` is the append time of the oldest task the topics retain after
the scan, and is left out when they retain none; with no task listed the
table is `No tasks` on standard error. It ends with
`Warning: tasks deleted by retention are not listed` on standard error.
`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `pool` | string | the pool |
| `action` | string | `rotated` |
| `suspect_keys` | array of strings | the suspect key IDs |
| `oldest_task` | string | the append time of the oldest task retained; omitted with none |
| `oldest_task_age` | string | its age; omitted with none |
| `tasks` | array of objects | one `{run, tenant, key_id, credentials, appended}` per task, `credentials` an array of strings |
| `warnings` | array of strings | each warning's text |

The credential names are the task's own credentials and every credential
any terms record of the pool on `wherry.operator` gives the task's agent,
whatever the task's `supplied_credentials` names. The list can name a credential the envelope did not
hold; it never omits one it did, so rotating every listed credential covers
the exposure.

#### `rotate --tenant <tenant> --host <host> --storage`

Rewrites the kept bundle, `bundles/hosts/<tenant>/<host>.bundle`, of a live
host with the broker in `operator.yaml` and the tenant's S3 key pair as
`storage`, keeping the principal and password. A new broker address or a
rotated pair so reaches the host without a new password. It prints
`tenant=<tenant> host=<host> refreshed` with `bundle: <bundle>` and
`next: wherry host init <file> (on the host)` when the bundle changed, or
`unchanged` with the bundle alone. A rerun
changes nothing, so a refresh interrupted between a tenant's hosts is run
again for each of them. Hand the refreshed bundle to the host as the first
was. Its user runs `wherry host init <bundle>`, which replaces the host's
copy. It appends no record and changes nothing in Kafka. It refuses a
tenant or host that does not exist, is revoking or has ended; a missing
bundle, or a kept one carrying the CA earlier operators wrote, naming
`revoke --tenant <tenant> --host <host>`, which reissues the host with a new
password; and a bundle that is another principal's. It takes no lock: do not
run it beside a `revoke` of the same host, whose new bundle it can replace with
the one it read. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `host` | string | the host |
| `bundle` | string | the bundle's path |
| `action` | string | `refreshed` or `unchanged` |
| `next` | array of objects | `{command, where}`: `wherry host init <bundle>` on the host; omitted when unchanged |

### `wherry operator approve`

```sh
wherry operator approve <id>
wherry operator approve --all
```

A host asks for a new Kafka password with a credential request, which
[`host rotate --scram`](#wherry-host-rotate) and
[`host init`](#wherry-host-init) write to `wherry.requests`. The request holds
the salt, iterations and salted form of a password the host generated, signed
with the host key, and names the credential ID it replaces; the password
itself stays on the host. A request ID, like a credential ID, is 16 random
bytes in lowercase hex: 32 characters, such as
`3f9c0a1e7b5d4c2a9e8f6b1d0c7a5e3f`. `approve <id>` approves the request with
that ID, and `approve --all` every pending request.
[`list requests`](#wherry-operator-list) shows what is there.

`approve` holds the [operator lock](operations-operator.md#concurrent-operator-commands)
from before its first read to its exit. It:

1. reads `wherry.requests` and checks each record on its own: a record that
   does not decode, does not verify against the current key of the host it
   names, or names another host than the one that signed it is dropped;
   [`list requests`](#wherry-operator-list) counts such records in
   `Warning: <n> requests have a bad signature`;
2. finishes each approval an earlier `approve` began and did not finish;
3. records `expired` for each request no pass decided within 7 days of its
   first copy under the host's current key;
4. for each request it is asked for that is pending, with a salt of 16 to 64
   bytes, a 64-byte salted password and 4096 to 16384 iterations, records that
   its approval has begun, sets the salted password as the host's
   SCRAM-SHA-512 credential and records the decision;
5. moves the log start of `wherry.requests` past the decided requests, so no
   client can fetch them, keeping the undecided ones and the copies of an open
   approval; undecided requests stay until a pass decides them or records them
   expired. The bytes stay on the brokers' disks
   ([The requests topic](security.md#the-requests-topic)).

It prints an action line on standard output for each request it approved or
recorded expired, a pass finishing earlier approvals included, and an
`Error:` block on standard error for each that failed, then exits 1 when any
failed:

```text
request=3f9c0a1e7b5d4c2a9e8f6b1d0c7a5e3f tenant=acme host=mbp approved
```

A failure still exits non-zero, with the list on standard output.
`--format json` prints `requests`, an array with one object per request:

| Member | Type | Description |
| --- | --- | --- |
| `request` | string | the request's ID |
| `tenant`, `host` | string | the host that sent it |
| `action` | string | `approved` or `expired`; omitted for a failure |
| `error` | string | the failure; omitted otherwise |
| `next`, `alt` | array of objects | `{command}` for a failure, as its `next:` and `alt:` lines give them |

A request whose credential ID is no longer the host's is `stale` and is never
approved; the host files a new one. `approve <id>` of a request that is not
pending fails with `request <id> is <state>`, or `no request <id>` for an ID
the topic does not hold; of an ID two hosts' requests share it names both
hosts and does nothing.

When setting the credential fails, the approval stays open: the pass goes on
with the other requests, moves the log start past the decided ones and exits
non-zero. An error the broker returns for the user is printed alone, and
changed nothing. A timeout, a lost connection or an interrupt prints:

```text
Error: request=<id> still approving error="<broker error>"
  next: wherry operator approve <id>
  alt: wherry operator revoke --tenant <tenant> --host <host>
```

The upsert may be applied at any time, over a later approve or revoke of
this host. When the decision record is refused, the pass prints the refusal
with `next: wherry operator revoke --tenant <tenant> --host <host>`, and
exits non-zero. That happens only when a
`revoke` or `remove --host` ran from another copy of the operator directory
meanwhile, which the lock does not see.
[Approve a host's credential request](operations-operator.md#approve-a-host-s-credential-request)
says what to do after each.

### `wherry operator reject`

```sh
wherry operator reject <id>
```

Records the request with that ID rejected, prints `request=<id> rejected`, and deletes
decided requests as `approve` does. It holds the
[operator lock](operations-operator.md#concurrent-operator-commands). It
refuses an approval that has begun with `approval of <id> has begun; run
approve to finish it`, and does nothing for an ID two hosts' requests share.
`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `request` | string | the request's ID |
| `action` | string | `rejected` |

### `wherry operator revoke`

```sh
wherry operator revoke --tenant <tenant> --host <host>
```

Gives a live host a new random Kafka password and a new enrolment, and writes
its kept bundle, `bundles/hosts/<tenant>/<host>.bundle`. Use it when a host's
password may be known to someone else, to replace a lost bundle, to change the
broker address a host uses, to repair a host add that failed after its record
was written, and to give a host enrolled before host credential rotation its
credential ID. To keep a host out, [remove](#wherry-operator-remove)
it instead ([Security](security.md#host-credential-rotation)).

`revoke` holds the [operator lock](operations-operator.md#concurrent-operator-commands)
from before its first read to its exit, its wait included. It:

1. checks that `connections.max.reauth.ms` is bounded on every broker, before
   it changes anything;
2. records that the host's credential is reset: from then no request of the
   host can be approved, and an approval an `approve` left unfinished is
   closed, void;
3. applies the host's quotas;
4. sets a random password on the host's principal;
5. logs in with it on every broker the metadata lists, retrying a refused
   login for up to 2 minutes;
6. waits `connections.max.reauth.ms`, the largest across the brokers, so that
   no session opened with an earlier password remains;
7. logs in with it on every listed broker again;
8. records a new enrolment ID;
9. writes the kept bundle and prints:

```text
tenant=<tenant> host=<host> revoked
  bundle: <bundle>
  next: wherry host init <file> (on the host)
```

and on standard error
`Warning: a session opened with the old password can last up to <duration> more`.
`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `host` | string | the host |
| `bundle` | string | the bundle's path |
| `action` | string | `revoked` |
| `next` | array of objects | `{command, where}`: `wherry host init <bundle>` on the host |
| `warnings` | array of strings | each warning's text |

The host is offline until its user runs `wherry host init` with the new
bundle, which files a credential request at once. A refused login at step 5
after 2 minutes, a broker a login cannot reach, and any other failure end the
command on the error, as `probe incomplete: <error>` for a login. A login
refused at step 7 ends it with:

```
the password revoke set is refused after its wait: an upsert from an earlier command was applied after it, and an old password may work; run revoke again
```

None of these records the enrolment or writes a bundle. Run `revoke` again: a
run starts from step 1 with a new password, whatever an earlier one left.
[Revoke a host's password](operations-operator.md#revoke-a-host-s-password)
says what each outcome means.

### `wherry operator storage`

```sh
wherry operator storage --tenant <tenant>
printf '%s\n%s\n' "$ACCESS_KEY" "$SECRET_KEY" | wherry operator storage --tenant <tenant> -
```

Records the S3 access key and secret key the store's administrator issued
for a live tenant, once, in `storage/<tenant>.yaml` under the working
directory, mode 0600 in a directory mode 0700, and adds `storage/` to the
directory's `.gitignore`. The pair goes into every host bundle of the tenant
that `add --host`, `revoke` or `rotate --storage` writes from then
on ([S3 storage](operations-hosts.md#s3-storage)), and into no Kafka record.
It prints the file and, for each live host of the tenant, the `rotate
--storage` that puts the pair into its kept bundle:

```text
tenant=acme recorded
  storage: storage/acme.yaml
  next: wherry operator rotate --tenant acme --host laptop --storage
```

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `tenant` | string | the tenant |
| `storage` | string | the file holding the pair |
| `action` | string | `recorded` |
| `next` | array of objects | `{command}`: `wherry operator rotate --tenant <tenant> --host <host> --storage`, one per live host |

On a terminal it asks for the access key, then the secret key, each with a
masked input that prints nothing back and no answer line, as `operator init`
asks for the super user's password. With `-` it reads both from standard
input, as a password manager pipes them: exactly two non-empty lines, the
access key then the secret key, with or without a final line break. Both
keys are checked before anything is written, and the file is replaced
atomically, so a refusal or a failed write keeps the pair on file. Ctrl-C at
either question writes nothing. No value reaches an error, the output or a
record. It refuses:

| Refused | Message |
| --- | --- |
| standard input that is a terminal, with `-`, before it is read | `standard input is a terminal; leave out - to be asked for the storage keys, or pipe them in, the access key then the secret key, one per line` |
| standard input holding other than two non-empty lines | `standard input must hold exactly two lines: the access key, then the secret key` |
| no terminal and no `-` | `storage has no terminal to prompt on; pipe the access key and the secret key in, one per line, with -` |
| a key that is empty or holds whitespace or a control character, which would sign every request wrong | a fixed message naming which key |
| a tenant that is absent or has ended | `tenant absent; use add --tenant first` or `tenant has ended` |

A changed pair reaches a host only through its bundle: run
`rotate --tenant <tenant> --host <host> --storage` for each host and redistribute, as
[Rotate a tenant's storage keys](runbooks.md#rotate-a-tenant-s-storage-keys)
walks through. `remove --host` and `remove --tenant` leave the pair where
it is; the store's administrator disables it.

## Receiver commands

### `wherry receiver run`

```sh
wherry receiver run [--config-file <file>]
```

Runs a receiver as the principal of the bundle its [local
configuration](configuration-receiver.md#receiver-local-configuration) names,
verifying the broker's certificate, and its pool's bucket, against the
machine's trust store plus the configuration's `ca_cert`. A configuration or
bundle keeping a CA setting of earlier releases is refused naming the key. When neither the trust store nor
`ca_cert` trusts the broker's certificate, the failure says so and names the
configuration: with no `ca_cert` set, install the CA that signed it in the
machine's trust store or set `ca_cert` there; with one set, that the
certificate is signed neither by the trust store nor by the CA in `ca_cert`
([Broker and S3 trust](security.md#broker-and-s3-trust)). Go's x509 error
ends the message.
`--config-file` defaults to `/etc/wherry/config.yaml`; without the flag and
without that file, the receiver runs [without a
file](configuration-receiver.md#without-a-file), reading its bundle where
its platform puts it, and refuses to start naming the path when nothing is
there; its hint on an unknown authority then names the new file and the
fields the file must also set. It creates the
configuration's `state_dir` with mode 0700 and keeps `signing.key`, a
private JWK with mode 0600, in it, and in `pool-keys/` one file with mode
0600 per pool key it holds: the private JWK, its creation time, the append
time of the committed snapshot first read back naming it current, and its
deadline.
On start it:

1. takes an exclusive lock on `receiver.lock` in `state_dir`, held until it
   exits, so a second receiver on the directory, or a
   [`receiver rotate`](#wherry-receiver-rotate), fails with
   `state directory <dir> is held by another receiver process`, and a lock
   the file system refuses fails with `lock state directory <dir>` and its
   error;
   then settles a leftover `signing.key.next` as a host command settles
   [`<host_key>.next`](#wherry-host-rotate);
2. registers its public key on its key topic when the topic is empty, and
   fails when the topic holds another key;
3. waits for its configuration record on `wherry.operator` and validates it
   against the pool's terms;
4. for each plugin profile in turn, resolves its [platform
   credential](configuration-receiver.md#platform-credentials), starts its
   [plugin](#plugins) from `plugin_dir` when no earlier profile has, and
   configures the profile;
5. reads its pool's events once, and starts advertising and claiming;
6. joins the pool's custodian group, `p-<pool>.custodian`, on
   `wherry.pool.<pool>.custodian` with its receiver ID as the static
   instance ID, and acts as the pool's key custodian while the group
   assigns it the topic's partition. A receiver whose membership ended
   leaves the group and never acts as custodian.

It logs its own lines to standard output with the prefix `receiver: `;
plugin and link lines are hclog lines named `plugin`. Plugin lines, the
plugin's raw standard error that go-plugin relays, and profile configure,
sweep and readiness errors carry the
[marker](security.md#credential-envelopes) of each credential value
delivered to a run the receiver holds, and of each [platform
credential](configuration-receiver.md#platform-credentials) value, in place of
the value. On `SIGINT` or `SIGTERM` it stops claiming, closes its idle claims
and lets each held run go on for up to the local configuration's
[`drain_timeout`](configuration-receiver.md#drain-timeout-and-the-stop-window),
default `20s` without a file and `0s` when a file leaves it out
([Without a file](configuration-receiver.md#without-a-file)). It then commits
the pending transcript of each run still held, releases their tasks and exits,
leaving their jobs running. Those
commits, releases and acknowledgements and the key custodian's drain all end
within `drain_timeout` plus 5 seconds of the signal, so a stop takes at most
that; a run whose commit does not complete by then is left unacknowledged
for its acquisition lock to return. Set the
platform's stop window as in
[Drain timeout and the stop window](configuration-receiver.md#drain-timeout-and-the-stop-window).
When a
configuration record that differs from its own appears, it stops claiming,
lets each held run end with no time limit and fails with
`receiver configuration changed`. A configuration record whose plugin is not a
valid plugin name ends it with
`configuration: profiles need unique valid names and a valid plugin`.
It refuses to start after its membership end.

With `metrics_addr` set it serves its [metrics](#metrics) at `/metrics` on
that address, and fails at start when it cannot listen there. Without it
it serves none.

#### Key custody

While the custodian group assigns it the snapshot topic's partition, the
receiver is its pool's key custodian: it publishes snapshots, rotates the
pool key, answers open requests every 2 seconds, and on a stop hands custody
to a successor and re-keys its tasks.
[Key custody](design.md#key-custody) gives the mechanism, and
[Pool keys and the key custodian](concepts.md#pool-keys-and-the-key-custodian)
the model. On `SIGINT`, `SIGTERM` or a configuration change, every step of
a custodian's drain ends within `drain_timeout` plus 5 seconds of the stop.

| Log line | When |
| --- | --- |
| `custodian: took over pool <pool> (WherryCustodianTakeover)` | its `takeover` snapshot is first read back; counts in `wherry_custodian_takeovers_total` with reason `takeover` |
| `custodian: fenced while assigned in pool <pool>; re-initialising to republish (WherryCustodianTakeover)` | its producer is fenced while it is assigned; counts in `wherry_custodian_takeovers_total` with reason `contested` |
| `custodian: fenced again within the session timeout in pool <pool>; standing down until assigned again` | a second fence within the group's 45-second session timeout |
| `custodian: stepping down in pool <pool>; waiting up to <timeout> for a successor` | a stop with a `drain_timeout` over `0s` |
| `custodian: no successor in pool <pool>; keeping the pool keys to their deadlines` | no successor's snapshot by the end of `drain_timeout`; it exits with its keys, and its restart continues as custodian |
| `custodian: leaving pool <pool> with no drain timeout; keeping the pool keys to their deadlines` | a stop with `drain_timeout` at `0s`; its successor publishes a `takeover` |

A snapshot commit with an unknown outcome counts in
`wherry_ambiguous_commits_total`. The custodian's suspended-pool drain logs
the line [`suspend`](#wherry-operator-suspend) shows.

### `wherry receiver rotate`

```sh
wherry receiver rotate --key [--format json|yaml] [--config-file <file>]
```

Replaces the receiver's signing key while the receiver is stopped. It reads
the local configuration as `run` does, connects as the bundle's principal and
takes the lock `run` holds on `state_dir`, so beside a running receiver it
fails with `state directory <dir> is held by another receiver process` and
changes nothing, and a receiver started beside it fails the same way. It
refuses a receiver that has never started, whose key topic is empty, with
`receiver has never started, so it has no key to rotate: its first start
registers one`, and a state directory whose key is not the key topic's
current key, as a restored backup or the wrong volume holds, with `receiver
key topic holds another key than the state directory`; neither writes
anything. A rotation Kafka refuses for want of a grant fails with `denied
rotate key` and Kafka's error. Otherwise it settles a leftover `signing.key.next`, writes
the new key to `signing.key.next`, publishes a `rotate`
[key record](a2a-extension-v1.md#key-records) signed by the old and new keys
to the receiver's key topic, renames the file over `signing.key` as
[`wherry host rotate --key`](#wherry-host-rotate) does, and prints the new
key's ID as the action line and the old key's ID under it:

```text
key_id=<new key id> rotated
  old_key_id: <old key id>
```

`--format json` prints the members `host rotate --key` prints
([`host rotate`](#wherry-host-rotate)). Its fields may change in any release. The procedure is stop, rotate, start:
[Rotate a receiver key](operations-receivers.md#rotate-a-receiver-key).

### Plugins

The receiver ships with no plugins. For each plugin in its configuration
it runs `wherry-plugin-<type>` from the plugin directory, one process per
plugin, and configures every plugin profile of that plugin in it.
[wherry-plugins](https://github.com/benemon/wherry-plugins) holds the
plugins, `nomad` among them.

The plugin directory is made absolute and `PATH` is never searched. The
binary may be a symbolic link; the receiver resolves it and runs the file it
names. When the receiver starts a plugin,
[go-plugin's `SecureConfig`](https://pkg.go.dev/github.com/hashicorp/go-plugin#SecureConfig)
checks the binary's SHA-256 against the pin the receiver's record holds for
its type (`plugin_sha256` in the file
[`apply --receiver`](#wherry-operator-apply) reads). The receiver
refuses a plugin whose type has no pin, with
`plugin type <type> has no pinned SHA-256; set plugin_sha256.<type> in the receiver's file and run apply --receiver`,
and a binary whose SHA-256 differs, exiting with
`profile <name>: plugin type <type>: <path> has SHA-256 <hex> and the pin is <hex>`.
A type with no binary in the directory is a configuration error, and the
receiver exits with `profile <name>: no plugin for type <type>`. A plugin checks its profile's
`config` section when the receiver calls its `Configure`, and the receiver exits with
`profile <name>: ...` on an error.

A plugin inherits the receiver's environment. The receiver passes each
profile's name, pool, agent and merged `config` section to the plugin, less
the `credential` key, and the value of the profile's [platform
credential](configuration-receiver.md#platform-credentials) when it names one. A
profile with a `credential` name its local configuration has no source for
fails its configuration with an error naming the profile and the
credential.

[Plugin protocol](plugin-protocol.md) specifies what a plugin implements and
how it talks to the receiver. The receiver refuses a plugin of another
plugin protocol version at its start, as for a version 9 plugin,
`incompatible API version with plugin. Plugin version: 9, Client versions: [13]`,
so the receiver and its plugins upgrade together. It refuses a plugin that
offers no TLS certificate, and logs a Dispatch over 64 MiB as
`dispatch rejected: message too large`. A plugin that cannot deliver an
input reports it, and the run ends `TASK_STATE_FAILED` naming it.

Each advertisement gives every profile's sweep and readiness call one
advertise interval, 30 seconds; a call that runs out counts as not ready
and is logged. Each offer carries the profile's declared inline input limit;
negative limits are invalid.

Each scrape of `/metrics` calls every profile's `Metrics` at once, each within
2 seconds, and the plugin answers with samples of the `wherry_plugin_`
families ([Metrics](plugin-protocol.md#metrics)). The receiver drops a
sample, and counts it in `wherry_metrics_dropped_total` by reason, when:

- its family is not one of the four (`unknown_family`);
- it has a label key the family lacks (`unknown_label`);
- a label value is outside the family's set (`label_value`);
- its kind is not the family's (`kind`);
- its value is not finite, or a counter is negative (`value`);
- it repeats a series of the same answer (`duplicate`).

It sets every sample's `profile` label to the name of the profile it
answered for, so a plugin cannot report for another profile. A call that fails
or runs out is counted as `error` or `timeout`, and the scrape serves that
profile's samples from its last answer.

The receiver pings each plugin every 10 seconds and kills one that fails
the ping or does not answer within 5 seconds, logging
`plugin did not answer a ping; killing it`. Each Configure call has 30
seconds. When a plugin exits, or is killed, the link logs `plugin exited` as a
`plugin` line, and the receiver logs `stopping: plugin <type> exited` and
exits non-zero with `plugin <type> exited`, starting no other plugin process. It
stops claiming at once and leaves the runs it holds unacknowledged with their
jobs running; once the broker delivers their tasks again, the restarted
receiver or another member adopts each job and follows it from its last
offset.

A plugin's `Follow` may fail at any time, and the receiver recovers the
stream ([Follow](plugin-protocol.md#follow)). When `Follow` fails, the receiver asks
`Lookup` for the run's job and logs
`run <id>: follow failed (<class>); following again from offset <offset>`
once per run for each class. A running job (`job running`) it follows
again from the end of the last line it took, as it does a lost plugin link,
and a failed `Lookup` (`lookup failed`) it retries, a second apart, until the
run passes `task_ended_by`, when it ends with that bound. An ended job
(`job ended`) it follows once more from that line end. A job that
never started is a `platform` start failure. Otherwise the run fails with
`log stream failed`.

A receiver with no ready profile advertises with no offers, so it stays
`live` with READY `0/<n>` in `host receivers`, and placement passes over it. A
job its plugin reports never started is a `platform` start failure: the
receiver purges the job and retries it in place
([In-place retries](a2a-extension-v1.md#in-place-retries)), then returns the
task to the pool. A job that never
started with class `fetch` instead ends the run `TASK_STATE_FAILED` with
`an S3 input was not fetched, or did not match its size and SHA-256`.

A plugin may report, with a job that never started, the platform's reason
in `Terminal.Reason`, which can quote the run's material. The receiver logs
`run <id>: job never started (<class>): <reason>`, or the line without the
reason when there is none. It replaces each delivered credential value in
the reason with its redaction marker, as it does in published output, and
each `http://` or `https://` URL with `[redacted-url]`, turns line breaks
into spaces and cuts the result to 512 bytes. For class `fetch` the line is
`run <id>: job never started: an S3 input was not fetched`, and a reason,
which can quote a presigned URL, is logged as `[omitted]`. The reason goes
to the receiver's log only.

A plugin returns a failed platform call as a
[`pluginsdk.Error`](plugin-protocol.md#errors). The receiver logs a
plugin call's error as `op=<op> class=<class>: <text>`, without
`class=` when the plugin gives none, or as its text alone when the error
has no operation, under the rules for a
reason above. A run's calls (dispatch, lookup, follow, stop, collect, purge
and release) replace each credential value delivered to the run with its
redaction marker; an adopter's lookup comes before its envelope opens and has no
values yet. The pool's calls (sweep, readiness and configure) belong to no run and
replace each value delivered to a run the receiver holds and each platform
credential value. Every call's text has its URLs replaced, its line breaks
turned into spaces and is cut to 512 bytes. A profile's configure error ends
the receiver with `profile <name>: <text>`.

A receiver adopts a run's existing job only when the profile and agent
recorded in its platform metadata match the profile that finds it. It
leaves a job whose profile is another of its profiles to that profile, and
stops and purges
any other job under the run's ID and dispatches the run again.

### Metrics

A receiver with `metrics_addr` set serves its metrics in the Prometheus
text format over plain HTTP. `GET /metrics` is the only route; every other
path answers 404, and a method other than GET or HEAD on `/metrics`
answers 405. The scrape holds the Go runtime (`go_`) and
process (`process_`) families, `wherry_build_info` with `version` and
`revision` and value 1, and the [families](metrics.md#families), each with
the label `pool`.

[Metrics reference](metrics.md) lists the families, their labels and the
histogram buckets.

## Host commands

The host user's commands run under `wherry host`.

### Shortcuts

`wherry submit`, `wherry result`, `wherry status`, `wherry events`,
`wherry logs` and `wherry cancel` are shortcuts for `wherry host submit`,
`result`, `status`, `events`, `logs` and `cancel`, with the same arguments and
flags. No other command has a shortcut.

### `wherry host init`

```sh
wherry host init [<bundle>] [--config-file <file>] [--ca-cert <pem>|@<file>|@-] [--format json|yaml]
```

Sets the host up from its bundle, and configures it for every pool its tenant
is entitled to:

1. With `<bundle>`, it reads the bundle and copies it to the configuration's
   bundle, mode 0600, replacing the file there atomically:

   | Configuration | Where the copy goes |
   | --- | --- |
   | the default configuration | `bundle.yaml` in the [configuration directory](configuration-host.md#client-configuration), `$XDG_CONFIG_HOME/wherry/` or by default `~/.config/wherry/`, named as `bundle` in the configuration even when it named another bundle |
   | one at another `<path>` that names a `bundle` | that `bundle` |
   | one at another `<path>` that names none | the [default bundle path](configuration-host.md#a-configuration-away-from-the-default-path), `<path>.bundle.yaml`, named as its `bundle` |

   The configuration directory is made mode 0700. Elsewhere, a directory
   init creates is mode 0700 and an existing one keeps its mode. Before
   writing anything it refuses when the bundle's destination,
   `<path>.host.key` or `<path>.state` exists and is not the file the
   configuration already names, such as another configuration or another
   host's bundle or key, naming the path and the setting (`bundle`,
   `host_key`, `state_dir`) that avoids it. A rerun on an initialised
   configuration succeeds. Explicit `host_key` and `state_dir` paths and
   the configuration directory's files are not checked. Without `<bundle>`,
   it uses the bundle the configuration names, and refuses when it names
   none.

   A bundle of a new enrolment, one whose principal or `enrolment` differs
   from the installed bundle's, or the first, is installed whole, and
   `scram.next` beside it is removed. A bundle of the installed enrolment,
   such as one [`rotate --storage`](#rotate-tenant-tenant-host-host-storage)
   rewrote, gives its broker address and `storage`, and the installed
   password and any pending request are kept.
2. It verifies the broker's certificate against the machine's trust store
   plus the configuration's `ca_cert`, which `--ca-cert` writes: the PEM
   text, `@<file>` for a file's contents or `@-` for standard input, as every
   flag that takes a value reads it, with every CR removed, so `"$(cat
   ca.pem)"` of a CRLF file reads as the file does. An empty value, and a
   value from which Go reads no certificate, a bare path among them, are
   refused before anything is written; init dials nothing with the value
   itself, and reads the configuration back before it connects. A
   configuration or `<bundle>` keeping a CA setting of earlier releases is
   refused naming the key. When neither the
   trust store nor `ca_cert` trusts the broker's certificate, the failure
   says so and names the configuration: with no `ca_cert` set, install the
   CA that signed it in this machine's trust store or set `ca_cert` there;
   with one set, that the certificate is signed neither by the trust store
   nor by the CA in `ca_cert`
   ([Broker and S3 trust](security.md#broker-and-s3-trust)). Go's x509
   error ends the message, and every host command fails so.
   When the file is new or step 1 changed it, init writes the
   configuration now, before it connects.
3. It creates the host key at `host_key`, by default `host.key` in the
   configuration directory for the default configuration and `<path>.host.key`
   beside any other, a private JWK (RFC 7517) with mode
   0600, unless the file exists, creating its directory with mode 0700. It
   registers the key on the host's key topic when the topic holds none. It
   fails when the key topic holds another key. After a new enrolment it then
   files a credential request, as [`host rotate --scram`](#wherry-host-rotate)
   does, which its result names: a bundle's password is for enrolment alone,
   and works only until the operator approves the request.
4. It reads every entitled pool's terms. On a terminal it asks by topic:
   Credentials, Git, Storage, then Summary. A credential whose every target
   is a [catalog variable](credential-variables.md) gets no question and no
   line: the host reads the variable where submits run. A missing
   credential's question, for any other environment target and for a file
   target, is
   labelled with its first description in sorted pool order, then the terms'
   agent order, else its name, with `(optional)` when every use is optional.
   Choose Environment variable, File or Command. Environment variable lists detected non-empty targets, then New
   variable; taking a detected target needs two Enter selections. The description
   under the question explains its scope across pools.
5. For each missing Git host, choose Anonymous over https, Credential over
   https or SSH. HTTPS uses the root prefix; set custom HTTPS path prefixes
   by editing the config. SSH requires an `ssh://` prefix for that host and
   a readable known_hosts file, stored as an absolute `host_key` path.
   Init lowercases the host, maps punctuation to hyphens and allocates
   `git-<host>` or `git-<host>-ssh`, truncating and adding `-2`, `-3` and up
   to avoid another pair's name. An unassociated existing source with the
   generated name is presumed to belong to that pair and reused. Existing
   sources are kept; Configured credential uses an existing credential instead.
6. When the bundle carries the tenant's S3 key pair as `storage`, every
   entitled pool with storage uses it and nothing is asked. Otherwise, for
   all missing entitled S3 pool mappings together, Key sources asks for
   the access and secret key sources. Both sources and all missing mappings
   are committed together; cancelling either source discards the pending
   pair. New names are `s3-access-key` and `s3-secret-key`, with numeric
   suffixes on collisions. Configured credential reuses a named source.
   Set per-pool keys by editing the config, which win over the bundle's
   pair for that pool; existing mappings are kept.
7. When answers changed the configuration, it writes it again, then prints
   its result on standard output, after Summary on a terminal:

   ```
   key_id=<key-id> registered
     config: <path>
   request=<id> sent

   POOL         AGENT        READY  CREDENTIAL               TARGET                       SOURCE    STATUS
   acme-agents  claude-code  false  claude-code-oauth-token  env:CLAUDE_CODE_OAUTH_TOKEN  variable  missing
     doc: https://benemon.github.io/wherry/install-host#credential-sources
   ```

   The `request=` line appears only after a new enrolment. The table has a
   row per credential of each entitled agent, pool by pool, in the terms'
   order, and a row with `-` credential cells for an agent with none.
   READY says the agent has a source for every required credential.
   TARGET is `env:<variable>` or `file:<file>`. SOURCE is where the value
   comes from: `variable` for a [catalog variable](credential-variables.md),
   `env`, `file` or `command` for a source the configuration names, `-` for
   none. STATUS is as [`host receivers`](#wherry-host-receivers) gives it,
   `unchecked` for a command, which init never runs. A `doc:` line under the
   table links [Credential sources](install-host.md#credential-sources) when
   a catalog agent is not ready. Each Git host and entitled pool's S3
   storage still without a source prints
   `Warning: git_host=<host> has no source` or
   `Warning: storage=<pool> has no source` on standard error.

Choose Skip to leave a request for later, or Back in a nested list to return.
In Git and Storage, Skip on a source returns to the host or S3 storage
question; choose Skip there too to leave the setting for later.
Blank Variable, File, Command or known_hosts returns; blank SSH prefix uses
`ssh://git@<host>/`. Every answer is trimmed of surrounding whitespace, so
whitespace-only input counts as blank. Tab accepts completion for paths,
command words and variable names; Up/Down and ctrl+n/p cycle suggestions.
Hidden paths can be typed explicitly.

Each question owns its input. Type after it appears: bytes typed before the
next form starts may be lost. Ctrl-C ends init with `interrupted`, losing
answers not yet written. If the terminal misbehaves after an abnormal exit,
run `stty sane`.

The configuration path is `--config-file` or `WHERRY_CONFIG`, else
`config.yaml` in the configuration directory. A configuration at any other
path, made absolute with no symlink resolved, keeps its bundle, host key
and state directory beside it, as `<path>.bundle.yaml`, `<path>.host.key`
and `<path>.state/`, so two configurations never share a host key; the
default configuration named relatively, or through a link to it once it
exists, is still the default. Explicit `bundle`, `host_key` and
`state_dir` values are kept. Writes use mode 0600 even
for existing files, with references to sources, never values. A re-run
keeps existing entries and asks only for missing settings. When standard
input or standard error is not a terminal, or with `TERM=dumb`, init asks
nothing and prints the same result; S3 storage is listed missing only when
the bundle carries no pair. With no entitlement it prints on standard error:

```text
Warning: tenant=tenant-a entitled to no pool
  next: wherry operator allow --tenant tenant-a --pool <pool> (on the operator)
  next: wherry host init
```

`--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `key_id` | string | the host key's ID |
| `key_action` | string | `registered` |
| `config` | string | the configuration's path |
| `request` | string | the credential request's ID; omitted without a new enrolment |
| `request_action` | string | `sent`; omitted without a new enrolment |
| `pools` | array of objects | one `{pool, agent, ready, credentials, doc}` per entitled agent, `ready` a boolean, `credentials` as [`host receivers`](#wherry-host-receivers) lists them and `doc` the `doc:` link, omitted when there is none |
| `missing` | array of objects | one `{kind, name}` per Git host (`git_host`) and pool storage (`storage`) without a source |

### `wherry host rotate`

```sh
wherry host rotate --key [--format json|yaml] [--config-file <file>]
wherry host rotate --scram [--format json|yaml] [--config-file <file>]
```

Each form rotates the one credential it names.

#### `host rotate --key`

Replaces the host key with a new one:

1. It refuses while a run this host submitted has a latest state that is
   not terminal, as `wherry status` shows it, and names those runs. A
   receiver admits a task only under its host's current key.
2. It writes the new key to `<host_key>.next` with mode 0600 and syncs the
   file and its directory.
3. It publishes a `rotate` [key record](a2a-extension-v1.md#key-records),
   signed by the old and new keys, to the host's key topic and waits for the
   broker's acknowledgement.
4. It folds the key topic again. When the topic's current key is the new
   key, it renames `<host_key>.next` over `host_key`, which removes the old
   private key, and syncs the directory. It then prints:

   ```
   key_id=<new key id> rotated
     old_key_id: <old key id>
   ```

   `--format json` prints:

   | Member | Type | Description |
   | --- | --- | --- |
   | `key_id` | string | the new key's ID |
   | `old_key_id` | string | the old key's ID |
   | `action` | string | `rotated` |

Stop every other wherry process of the host first, such as the MCP server
and any `wherry result`; they hold the old key.

Every host command that finds `<host_key>.next` folds the host's key topic
before anything else. When the current key is the next key's, it renames
`<host_key>.next` over `host_key`; when it is still the old key, it removes
`<host_key>.next`. It fails when the current key is neither.

`host rotate --key` sends no pending credential request again under the new
key. Run `host rotate --scram` to send it again, signed with the new key.

#### `host rotate --scram`

Asks the operator for a new Kafka password. The host generates a random
password, salts it with PBKDF2-HMAC-SHA-512 at 4096 iterations, writes the
password and the signed request to `scram.next` beside the bundle, mode 0600,
and sends the request to `wherry.requests`, printing `request=<id> sent`. The
password never leaves the host: the request carries the salt and the salted
password, which the operator [approves](#wherry-operator-approve). While the
request is pending, `host rotate --scram` sends the same request again,
signed again when the host key has changed, and prints
`request=<id> resent`. `--format json` prints:

| Member | Type | Description |
| --- | --- | --- |
| `request` | string | the request's ID |
| `action` | string | `sent`, or the state the rotation found instead, as the lines below name it |
| `resent` | boolean | true for a request sent again |

A host with no credential ID recorded, one enrolled
before host credential rotation, is refused with `no credential ID is recorded
for this host; ask the operator to revoke and re-enrol it`.

Every host command, once connected:

- uses the requested password once it is approved, rewriting the bundle with
  it, removes `scram.next`, and prints `request=<id> approved` on standard
  error;
- removes `scram.next` once its request can no longer be approved, printing
  `request=<id> rejected`, `expired` or `void`, or `request=<id> superseded`
  when the host's credential ID has changed since it was filed.

A command logs in on the bundle's broker alone, with the bundle password, and
with the requested one when that broker refuses the first. While the broker
refuses both and a request is pending, the broker may not have applied an
approval yet, and the command tries again for up to 2 minutes. One that
connects with the requested password while the approval is under way prints
`request=<id> approving` and goes on. When the broker accepts neither,
the command fails with `neither the bundle password nor the requested one is
accepted; ask the operator to revoke and re-enrol this host`.

Brokers apply an approved password in turn. Right after an approval, a broker
other than the bundle's can still refuse the password the host now uses, and
the client does not retry that refusal: the command fails, printing `broker <id>
at <host:port> refused this host's password; a broker refuses a credential an
operator has just approved until it has applied it: run the command again`, and
running it again succeeds once that broker has applied the password.

`wherry host mcp` logs in with the password its bundle holds when it starts and
keeps it. After an approval it fails at its next re-authentication, with a tool
error saying to restart it; restart it to use the new password.

One process at a time changes the bundle and `scram.next`: each takes a lock
on `scram.lock` beside them, which is never removed, and reads
`wherry.operator` holding it. When that read does not finish in 30 seconds the
command fails with `could not read wherry.operator within 30s; nothing was
changed`. [Rotate the Kafka password](operations-hosts.md#rotate-the-kafka-password)
says what each message asks of you.

### `wherry host receivers`

```sh
wherry host receivers [--format json|yaml] [--config-file <file>]
```

Lists the receivers of every pool the tenant is entitled to, sorted by pool
and receiver, one row each:

```
RECEIVER  POOL         STATUS  IN_FLIGHT  CAPACITY  READY  LAST_ADVERTISED  AGENTS        GATED
r1        acme-agents  live    1          4         2/2    5s               claude,codex  -
r2        acme-agents  live    0          2         1/1    9s               claude        suspended
```

| Column | Content |
| --- | --- |
| the first two | the receiver and its pool |
| STATUS | `live` when the latest advertisement is dated within 120 seconds of now, either side, `stale` otherwise, `silent` when there is none, and `ended` after the receiver's membership end |
| IN_FLIGHT, CAPACITY | the runs the receiver holds and the tasks it claims at once, totals over its profiles from its latest advertisement |
| READY | the profiles its live advertisement offers, of all its profiles |
| LAST_ADVERTISED | the latest advertisement's age; `-` with none |
| AGENTS | its profiles' agents, comma-separated |
| GATED | for a live receiver, why its latest advertisement says it claimed no task, as the wire gives it: the first of `suspended`, `no_ready_offer`, `pending_run` and `draining` that held, as under [why a run waits](#why-a-run-waits); `-` while it claims or when not live |

A receiver with GATED set claims no task even when its profiles are ready
and below `replicas`. With none, `No receivers` prints on standard error.

`--format json` prints the [MCP `receivers` tool](mcp.md)'s result,
`receivers`, an array with one object per receiver:

| Member | Type | Description |
| --- | --- | --- |
| `receiver`, `pool` | string | the receiver and its pool |
| `profiles` | array of objects | `{name, plugin, agent, inline_limit, models, default_model, credentials, labels, ready, replicas, in_flight}`, `credentials` holding `{name, env, file, description, optional, configured, source, variable, status}`, `env` or `file` the target, `source` `file`, `env` or `command` from the configuration or `variable` for the credential's own catalog variable, `variable` the variable an `env` or `variable` source reads, and `status` `ready`, `unchecked`, `unset` or `missing`; `replicas` and `in_flight` are 0 for a profile that is not ready; optional values are omitted when unset |
| `capacity`, `in_flight` | integer | from the latest advertisement, totals over the receiver's profiles |
| `last_advertised` | string | RFC 3339 time of the latest advertisement; omitted when there is none |
| `status` | string | `live`, `stale`, `silent` or `ended` |
| `gated` | string | for a live receiver, why its latest advertisement says it claimed no task; omitted while it claims or when not live |

A profile's credentials are the agent's in the pool's terms, in the terms'
order. A credential's `status` is `ready` for a file source or a set
variable; `missing` for neither a [source](configuration-host.md#client-configuration)
the configuration names nor a set [catalog variable](credential-variables.md);
`unset` when the configured `env` source names an unset variable; and
`unchecked` for a `command` source, which this command never runs. Plugin
profiles, their plugins and their labels come from the receiver's
configuration record, and an agent's `models` and `default_model` from the
pool's [terms](configuration-operator.md#pool-terms) when it has them. A
profile is `ready` when the receiver is live and its advertisement offers it;
a live receiver with no ready profile lists each with `ready` false. A ready
profile's `replicas` is the tasks it claims at once and its `in_flight` the
runs it holds. A profile claims one task per replica, so a profile at
`in_flight` equal to `replicas` is full, whatever the receiver's totals show,
and a run placed on it waits. The profiles' `in_flight` need not add up to the
receiver's: a run is counted against the profile whose replica claimed it.
`inline_limit`, when set, is the most inline input bytes the offered profile
delivers.

### `wherry host submit`

Resolves a placement, a pool and a profile signature, signs the task and
publishes it to the signature's task topic in the chosen pool. It prints

```
run=<id> submitted
  pool: <pool>
```

and `Warning: unsupplied credentials: <name,...>` on standard error when the
placed agent has optional credentials this host could not resolve, or fails
with `no matching live receiver` when no live signature satisfies the
agent, model and selector. The agent's credentials come from the sources
the [client configuration](configuration-host.md#client-configuration) names,
else from their [catalog variables](credential-variables.md) in the
submitting process; each distinct source resolves once per submit, and a
configured source that fails refuses the task, as does a required
credential, or a named optional one, with no value.

`--format json` prints the [MCP `submit` tool](mcp.md)'s result:

| Member | Type | Description |
| --- | --- | --- |
| `run` | string | the run's ID |
| `pool` | string | the pool the task was placed in |
| `action` | string | `submitted` |
| `next` | array of objects | `{command}`: the `wherry result` command that collects the run |
| `unsupplied` | array of strings | the optional credentials this host could not resolve; omitted when empty |
| `skipped_hidden` | integer | the hidden entries skipped beneath input directories; omitted when 0 |
| `result` | object | with `--wait`, the object `result --format json` prints |
| `error` | object | with `--wait`, `{code, message}` when the wait failed before the run ended |

Before it publishes, it folds the host's key topic and refuses when the host
key is not the topic's current key, since receivers admit a task only under
that key. When `<host_key>.next` exists, the next host command completes the
interrupted `wherry host rotate --key`; otherwise the host was re-keyed elsewhere
and needs `wherry host init` on a re-provisioned host.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--agent` | the pool's default, then the signature with the most spare capacity: the free replicas of its ready profiles on live receivers that are claiming | agent to run |
| `--model` | the agent's `default_model` | model the agent runs, one of its `models` in the pool's terms |
| `--selector` | empty | [selector](#selectors) over plugin profile labels |
| `--prompt` | | the prompt: its text, `@<file>` for a file's contents, or `@-` for standard input |
| `--git <remote>[@<ref>]` or `--git .` | | repository the agent clones: an `https` or `ssh` URL, or `user@host:path`, at a branch, tag or commit, or without `@<ref>` at its default branch's commit; `.` is the working directory's repository, its origin at the commit checked out |
| `--git-path` | the repository name | checkout directory, relative to the agent's working directory |
| `--git-changes bundle\|patch\|none` | `bundle` | how the agent's commits come back: as the output `changes.bundle`, as `changes.patch`, or not at all |
| `--continue <run-id>` | | continue a run of this host with its context: from the `changes.bundle` `result` collected for a `--git` run, in that run's repository, returning the next bundle; or with any other run's collected outputs as the inputs `previous/<name>` |
| `--input <file>` or `--input <dir>` | | file the agent gets in `WHERRY_INPUT_DIR` under its base name, or directory whose files it gets as `<name>/<relative path>`, hidden entries skipped; one over the inline limits goes through the pool's bucket, at most 5 GiB; repeatable |
| `--credential <name>` | | name an optional credential of the placed agent the task cannot go without, at the target the pool's terms give it: the submit fails when this host cannot resolve it; one the host resolves is delivered without being named; repeatable |
| `--credential <name>:file=<file>` or `--credential <name>:env=<variable>` | | credential `<name>` from `credentials` in the client configuration, which the agent gets as the file `<file>` in `WHERRY_CREDENTIALS_DIR` or in the environment variable `VAR`; repeatable |
| `--output <name>` | | file the agent must leave in `WHERRY_OUTPUT_DIR`: the run fails without it; one over the pool's output limit returns through the pool's bucket, at most 5 GiB; repeatable |
| `--start-by` | `10m` | `task_started_by`: an RFC 3339 time, or a Go duration from now, by which the agent's job must start |
| `--end-by` | `2h` | `task_ended_by`: an RFC 3339 time, or a Go duration from now, by which the run must end |
| `--wait` | false | collect the result after publishing, as [`result`](#wherry-host-result-run-id) does, the fetch of a `--git .` run's bundle included |
| `--outputs-dir` | `<state_dir>/runs/<run>/outputs/` | where the run's outputs go; requires `--wait` |

An input's delivered name, like an output's, is a relative path of file names
joined by `/`, and no input name is a directory of another; `--input <file>`
delivers the file under its base name. `--input <dir>` delivers every file
beneath the directory as `<base>/<relative path>`, `<base>` the directory's
own name as given, a trailing slash removed, so `--input docs/` gives
`docs/guide/a.md` and `--input latest`, a link to `docs`, gives
`latest/guide/a.md`; `--input .` uses the working directory's name, and
`--input /` is refused. Entries named with a leading dot, files and
directories alike, are skipped, since no input name starts with a dot, and
`submit` prints `Warning: <n> hidden entries under <dir> skipped` on standard error. A
symbolic link, a device, a socket or a FIFO beneath the directory refuses the
submission naming it, as does a directory with no file left to send. Names
are checked before any file is read past its stat: every input's name,
across every `--input`, must be a portable path, unique, a directory of no
other and not under `previous/`, which is reserved for a continued run's
outputs, and a run carries at most 256 parts and S3 inputs, the prompt
included. The flag is repeatable and mixes with files; each file travels
inline or through the pool's bucket by size, as a file given alone does.

Each bound must fall after now, and travels in whole seconds. `submit`
refuses, before it publishes, an `--end-by` later than `--start-by` plus
six hours, and a `--start-by` later than the pool's `start_by_limit` from
now with `task_started_by is past the pool's start_by_limit`. A task whose
job has not started by `task_started_by` ends `TASK_STATE_FAILED` with
`not started by task_started_by (<time>)`.

`submit` refuses, before it publishes, a model outside the agent's
`models`, including any model for an agent with none:

```
invalid input: model opus is not in agent claude's models in pool acme-agents
```

Without `--agent`, `submit` considers only the agents whose `models` hold
the model, and refuses a model no agent of the pool holds. wherry does not
interpret a model name; the profile's plugin passes it to the agent as
`WHERRY_MODEL`.

`--prompt` is required and takes its value as every flag with a value does:
the text as given, `@<file>` for the contents of a file, `~` expanded, or `@-`
for standard input, as in `generate-brief | wherry submit --prompt @-`. `@-`
is refused when standard input is a terminal, `@` alone is refused, and a
value starting with `@` always names a file, which an error names. An empty
prompt, however given, fails with `--prompt is empty`. The other `--git-` flags
need `--git`, which takes three forms. `.` is the working directory's
repository. Otherwise, when the text before the value's last `@` is a remote,
it is the remote and the rest the ref, so `https://host/a@b` clones `a` at
`b`; when it is not, the whole value is the remote, so
`ssh://git@host/repo` and `git@host:repo` need no ref. `submit` writes a
`user@host:path` remote as `ssh://user@host/path`. The
[extension](a2a-extension-v1.md#git-input) gives the rules for the remote,
ref, path and host key. `submit` refuses, before it publishes, a remote
whose host is not one of the pool's [`vcs`](configuration-operator.md#pool-terms) hosts:

```
invalid input: git remote host github.com is not in pool acme-agents's vcs hosts
```

A remote without `@<ref>` is pinned when `submit` runs: the task carries the
commit the remote's `HEAD` names, read with `git ls-remote --symref`, so the
run clones what the default branch held at submit. A remote whose `HEAD`
names no commit, an empty repository's, is refused with `the remote's HEAD
names no commit: name a branch, tag or commit with @<ref>`.

`--git .` sends the repository holding the working directory, found by its
`.git`: the URL of its `origin` remote as the configuration holds it, before
any `insteadOf` rewrite, validated and written as any remote is, and the
commit `HEAD` names, which the agent checks out. The commit must be on the
remote: equal to a branch or tag tip `git ls-remote` advertises, or an
ancestor of one the repository holds. Anything else is refused, naming the
branch, or the commit when `HEAD` is detached:

```
invalid input: commit 0123456789ab is not on https://github.com/acme/app.git: push main first, or git fetch and retry
```

A remote-tracking ref does not count, since its branch may be gone from the
remote, and nothing is fetched, so a tip the repository lacks is not
checked: `git fetch` and retry. A repository without `origin` or without a
commit is refused with a hint, and uncommitted changes are neither checked
nor sent. `submit` writes nothing to the repository: it reads it with
`git config`, `git rev-parse`, `git cat-file` and `git merge-base` with
lazy fetching off, so a partial clone fetches nothing, and asks the remote
with `git ls-remote` from a directory of its own, the only call that carries
a credential. `--git .` needs `git` 2.45 or later, refused otherwise naming
the version. The run's local record keeps the repository's top level, and
[`result`](#wherry-host-result-run-id) fetches the returned `changes.bundle`
into its branch `wherry/<run>`; a `--continue` of the run, and a
resubmission, keep the repository.

Both forms run `git` on the host, from `PATH`, and are refused without it;
a remote with `@<ref>` runs none. That `git` reads no system or global
configuration, no `GIT_*` or `SSH_*` variable and no credential helper,
runs no hook, file system monitor or gc, never prompts, and inherits only
`PATH`, `TMPDIR`, `LANG`, `LC_ALL` and the proxy variables; in the
repository it reads the repository's own configuration, with
`safe.directory` set to the repository alone. Every command refuses every
transport but `file`, `ext`, which runs a program, among those refused, so a
`url.<base>.insteadOf` in the repository's configuration sends no command
anywhere it can run or reach; `git ls-remote` alone is allowed `https` and
`ssh`. `git ls-remote` uses the
matched `git` entry's credential: an `https` token as a `Basic`
`Authorization` header for the user `x-access-token`, passed through the
environment, which needs `git` 2.31 or later, refused otherwise naming the
version; an `ssh` key as a `0600` file removed after the call, read by `ssh`
with no configuration file, agent or other identity, trusting the entry's
`host_key` file alone. A remote under no entry is asked anonymously. An
error names the step and the exit status, `git ls-remote failed (exit
128)`, never git's output.

The clone's credential and host key come from the client configuration's
[`git`](configuration-host.md#client-configuration) entry whose `url` is the longest prefix of the
remote. The entry's credential joins the task as a task credential the agent
gets as the file `git-credential` in `WHERRY_CREDENTIALS_DIR`, so no
`--credential` may name it as well, and `submit` reads at most one byte over
the 8 KiB bound of its host key file. A remote under no entry clones without a
credential, and an `ssh` remote under no entry with a host key is refused.
With a host key, no input may be named `known_hosts`.

`--git` adds `changes.bundle` to the expected outputs; `--git-changes patch`
adds `changes.patch` instead, and `--git-changes none` adds nothing. Beside
`--git`, `--output changes.bundle` and `--output changes.patch` are refused
with `the changes file comes back by default with --git; drop --output
changes.bundle`, as is `--output changes.patch` beside `--continue`. A
receiver never requires a git input's
changes file, since a run that commits nothing leaves none, and charges it
against the pool's `output_limit` after every other output, so a large
bundle is the output that exceeds the limit, never a declared one. On a pool
with storage, a bundle over the limit returns through the pool's bucket like
any output ([S3 lane](#the-s3-lane)). `--output` refuses `:required`, since
every declared output is required, with `outputs are always required; drop
:required`, and `:s3` with `outputs move to S3 by size; drop :s3`.

The prompt asks the agent to write the bundle after every commit and once
more before it finishes, so a run that ends early after committing, by an
exit, a timeout or a cancel, returns the bundle of its commits so far, best
effort, when the agent followed the instruction. The run's upload policy
lasts ten minutes past the run's end-by time, and a run stopped at that
bound or by a cancel uploads within those ten minutes, so this holds
for a bundle sent through the bucket too. A patch is written once, at
the end, and a run that ends before then returns none. A collected bundle is
checked as bytes, by size and SHA-256; git checks its pack when the bundle is
fetched. A run killed in the middle of an export may also return
`changes.bundle.lock`, the export's partial file, which can be ignored.

`--continue <run-id>` starts the next round of work on a run's commits. It
reuses the run's `--git` remote, ref and `--git-path`, and takes the
credential and host key from the current client configuration, as `--git`
does. It follows the run's
[resubmissions](a2a-extension-v1.md#resubmission) to the last, and needs
that run's `changes.bundle`, which [`result`](#wherry-host-result-run-id)
records when it collects it. The new run:

- gets the bundle as the input `base.bundle`, uploaded through the pool's
  bucket, and the commands that check out the bundle's base commit. They do
  not check out the ref. They fetch the bundle and check out its head;
- returns its own commits since the base as `changes.bundle` through the
  pool's bucket, so each round needs only the latest bundle. As for any git
  input, the run completes without it: an agent that stops before its fetch
  leaves none. A round that adds no commit still returns the previous
  round's bundle;
- joins the run's A2A context, so every round of a chain shares the first
  run's ID as its `contextId`, and names the run it continues in
  `referenceTaskIds`.

A run that failed, timed out or was canceled may have returned a
`changes.bundle` too. It holds the commits up to the agent's last export, not
the agent's final state, and `--continue` starts the next round from there.

`--continue <run-id>` of a run without a git input delivers the outputs
[`result`](#wherry-host-result-run-id) collected for it as the inputs
`previous/<name>`, `previous/report.md` for the output `report.md`, each
read once from where `result` wrote it and hashed as it is sent, and joins
the run's A2A context as a git continuation does. The previous prompt and
reply do not travel; the reply arrives only when `reply.txt` was a collected
output. The new run takes no git input and asks for no output of its own
beyond `--output`; each previous output travels inline or through the pool's
bucket by size, as any input does, and over the inline limits without storage
the submission is refused as any input over them is. A run collected again
with another `--outputs-dir` is continued from the files of that collect.

`submit` refuses `--continue`, before it uploads or publishes:

- with `--git`, `--git-path` or `--git-changes`;
- with an `--input` or `--output` named `base.bundle` or `changes.bundle`,
  or an `--input` named under `previous/`;
- for a run this host did not submit under its tenant;
- for a `--git` run whose `changes.bundle` `result` has not collected or is
  missing, or whose bundle is not a git bundle with exactly one prerequisite
  and a `HEAD` ref, the form `git bundle create` gives
  `refs/wherry/start..HEAD`;
- for a `--git` run on a pool without storage, or without a storage
  credential for it: `continue needs a pool with storage and a host storage
  credential: the bundles travel through S3`;
- for a run without a git input that `result` has not collected: `run <id>
  has no collected outputs; run wherry result <id> first`;
- for a collected output that is missing, is no longer a regular file or
  cannot be read, naming it.

A bundle or a collected output whose bytes no longer hash to what `result`
verified is refused: an inline one as it is read, one uploaded to the bucket
after its upload, which is deleted. A run that continues
needs receivers and custodians of this release or later
([Upgrade](upgrade.md)).

`--input` and `--output` read everything after the first `:` in their value
as suffixes, so they refuse a path or name that holds a `:`.

Input files travel inline in the submission record under two limits. The
first is the smallest `inline_limit` declared for a profile among the chosen
pool's receivers' profiles that launch the placed agent and satisfy the
selector, read from each receiver's last advertisement, live or stale; an
ended receiver does not count, and an undeclared profile limit is zero and
sets none. The second is the pool's [record limit](configuration-operator.md#record-limit), which
`apply --pool` records in the terms: `submit` measures the signed submission
record against it. `submit` applies the profile limit to the input files
together, then the record limit to the record. Over either, a pool with
storage and a configured host storage credential uploads every inline input
through S3. Otherwise `submit` refuses before publishing, naming the profile
and its limit or the record's size and the record limit, and says that a pool
with storage would carry the inputs through S3. A record still over the record
limit with every input in S3 is refused naming the prompt's size and the
record limit. Input and credential file names are [file
names](a2a-extension-v1.md#submission), and output names relative paths of
them. A credential's environment variable matches `[A-Za-z_][A-Za-z0-9_]*`
and is none a plugin sets for the agent, such as `HOME` or
`WHERRY_CREDENTIALS_DIR`. The task's credentials have unique names and
targets, and none takes the target of one of the agent's credentials:

```
invalid input: task credential deploy-key takes the environment variable GH_TOKEN of one of agent codex's credentials
```

A task credential named as one of the agent's credentials that the run
gets, a required one or an optional one the host resolves, travels once in
the envelope and is delivered at both targets.

`submit` refuses, before it publishes, a task credential, a required
credential of the placed agent, or one `--credential <name>` names, that the
host has no source for, neither in the client
configuration's [sources](configuration-host.md#client-configuration) nor,
for a target the [catalog reads](credential-variables.md), in the
submitting process's variables:

```
invalid input: auth required: credential openai-api-key is not in this host's configuration
invalid input: auth required: credential claude-code-oauth-token has no source: CLAUDE_CODE_OAUTH_TOKEN is unset in the process that submits, and this host's configuration names no source for it
```

A required credential of the placed agent is delivered to every run. An
optional one is delivered to every run whose submit resolves it; naming it
with `--credential <name>` makes it one the task cannot go without, and
naming a required one changes nothing. The submission's
`supplied_credentials` names the agent's credentials delivered. An optional
credential the host could not resolve is named in the
`Warning: unsupplied credentials: <name,...>` line on standard error. The run goes without it, and its
[prompt](configuration-receiver.md#agent-contract) names it as not
supplied. `submit` refuses a name that is not one of the placed agent's
credentials:

```
invalid input: requested credential vault-token is not one of agent claude's credentials
```

A task credential with a target is not a request: a `github-token` task
credential, such as a git entry's, is delivered at the target the task gives
it, and the agent's `github-token` reaches its own target because the host
resolves the same source for it, as for every agent credential;
`--credential github-token` makes the agent's one the task cannot go
without.

### The S3 lane

An `--input` over the inline limits, and an output over the pool's
`output_limit`, use the pool's
[S3 lane](a2a-extension-v1.md#s3-inputs-and-outputs); the route is chosen
by size, so `--input` refuses a `:s3` suffix with `inputs move to S3 by
size; drop :s3` and `--output` one with `outputs move to S3 by size; drop
:s3`. `submit` refuses an input over the limits, before it uploads or
publishes anything, when the host has no storage keys for the pool, neither
the pair its bundle carries nor a
[`storage`](configuration-host.md#client-configuration) mapping in its
configuration, or the pool's terms no
[`storage`](configuration-operator.md#pool-terms):

```
invalid input: pool acme-agents has no storage for S3 inputs and outputs
```

An output over the limit on such a run is listed `exceeds output limit`.

On a pool with storage and a host with a storage credential for it, every
`submit` resolves the credential and presigns one S3 POST policy for the
run's output prefix, `wherry/<tenant>/<run>/outputs/`, valid until the
run's end-by time plus ten minutes, which the task's envelope carries; a
credential that fails to resolve, or a store that refuses to sign, fails
the submit whatever the inputs. The receiver returns each output within the
limit on the feed and uploads each one over it under the policy, so a run
need not declare which outputs are large.

It uploads each S3 input to `wherry/<tenant>/<run>/inputs/<name>` in the pool's
bucket with one PUT, then publishes the task with each input's name, size and
SHA-256 and no URL. S3 input names are file names, distinct from the input
files' names, and the run's parts and S3 inputs number at most 256 together. S3
inputs count against neither limit. When publishing fails, `submit`
deletes what it uploaded.

`submit` resolves the agent's credentials the host supplies and the task's
credentials, presigns the S3 inputs and the policy, and encrypts them in the task's
envelope under the pool's key; the host can go offline once it returns
([credential envelopes](security.md#credential-envelopes)). It refuses a run
whose envelope would pass 64 KiB, naming the envelope's size, and a run
whose source fails, naming the credential:

```
resolve credential <name>: its command exited with status 1
```

Before it places the task, `submit` resubmits each run in this host's
records that ended with the wherry event `key-lost` before its
`task_started_by` and has no produced replacement. The replacement is a new
run under a new run ID whose submission `replaces` the failed run
([Resubmission](a2a-extension-v1.md#resubmission)). `submit` logs
`run <id>: lost its pool key before it started; resubmitted as run <id>` on
standard error for each. A resubmission that fails is logged as
`run <id>: resubmit: <error>` and retried by the next host command that
reads the run. It does not fail the submission.

With `--wait`, `submit` prints its action line before it waits, then a blank
line and what `result` with no `--timeout` prints; under `--format` it prints
the one object once the wait ends. `--outputs-dir <dir>` sets the output
directory and requires `--wait`. The wait is `result`'s default bound: the
published `task_ended_by` plus the ten-minute upload grace and 30 seconds.
Downloads after the run finishes are outside that bound. On timeout its
error's `next:` line is the command to collect later. It exits with
`result`'s [exit codes](#exit-codes). Leaving the command does not cancel the
run.

### `wherry host cancel <run-id>`

Publishes a signed cancel of the run to its pool's events and prints
`run=<id> cancel requested`. For a run
this host resubmitted after it lost its pool key, the cancel goes to the last
replacement, and `run` names it. A run cancelled after it lost its pool key, before this host resubmitted
it, is not resubmitted. `--format json` prints the [MCP `cancel`
tool](mcp.md)'s result:

| Member | Type | Description |
| --- | --- | --- |
| `run` | string | the run cancelled: the last run of its resubmission chain |
| `action` | string | `requested` |
| `skipped` | integer | the run's records that failed verification; omitted when 0 |

A receiver applies the cancel when it holds the run or claims it. Until a
receiver reports a status of the run, `status` and `result` show
`cancel requested <time>; applies when a receiver claims the task`,
the time of this host's first cancel of the run, also after
`task_started_by`: a receiver that claims a cancelled run ends it
`task_state_canceled` without checking its bounds. Once a receiver reports a
status, the run's own statuses show the cancel.

A run takes no new input after `submit`
([Binding](a2a-extension-v1.md#binding)). To add a requirement to a run,
cancel it and submit again with the requirement in the prompt, or let it
finish and submit a follow-up that passes its outputs with `--input`.

### `wherry host result <run-id>`

Waits for a run to finish and collects it. Without `--timeout`, `result`
waits until the run's recorded `task_ended_by` plus the ten-minute upload
grace and 30 seconds, and at least one minute from now, so a finished run's
result stays readable however late `result` runs. The
[ten-minute upload grace](security.md#envelope-bounds) covers one 5 GiB output.
Several large S3
outputs left by one run stopped at `task_ended_by` are not covered. A run
recorded before `task_ended_by` was takes `2h10m` from its submission, the
default `--start-by` and `--end-by` together, and one this host has no
record of `2h10m` from now; the MCP `result` tool stops offering
`retry_after` at the same bound. `--timeout` sets the wait itself, longer or
shorter. `--outputs-dir <dir>` sets where the
run's outputs go, by default `<state_dir>/runs/<run>/outputs/`.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--timeout` | `task_ended_by` plus `10m30s`, at least `1m`; `2h10m` from the submission without a recorded `task_ended_by`, from now without a record | how long to wait for the run to end |
| `--outputs-dir` | `<state_dir>/runs/<run>/outputs/` | where the run's outputs go |

Standard output carries the result, the reply last:

```
Key    Value
---    -----
run    <run>
state  task_state_completed
model  <model>

OUTPUT          PATH                              SIZE
summary.md      <outputs dir>/summary.md          8213
changes.bundle  <outputs dir>/changes.bundle      601759
  next: git merge wherry/<run>

<the reply text>
```

`model` appears when the run's placement names one, and the outputs table
when the run returned outputs. The reply is each part of the status message
on its own line. `result` prints no transcript;
[`wherry logs`](#wherry-host-logs-run-id) reads it, and `wherry logs <id> > file`
keeps it. Standard error carries errors and the `Warning:` lines below.

`--format json` prints the [MCP `result` tool](mcp.md)'s reply, with two
differences. It never sets `retry_after`, since `result` waits to its
bound. `message` holds the whole reply, which `result` writes no file of,
so `reply` names its `sha256`, `size` and `cut` or `rejected` without a
`path`. A run that fails, ends in another state than
`TASK_STATE_COMPLETED` or times out prints the object all the same, with its
error object on standard error.

The status message's parts are the agent's answer or what went wrong, as its
[outcome file](configuration-receiver.md#agent-contract) reports it, or the
receiver's reason, for every state. A part prints as its text, its JSON
data, `[url <url>]`, or `[raw <media type> <n> bytes]`. For a
[reply](a2a-extension-v1.md#the-reply) over 64 KiB, the reply chunks'
verified bytes print whole in place of the preview the message carries, and
`result` writes no file of it. Standard error then says
`Warning: reply cut at the pool's limit` when the reply was longer than the
pool's `reply_limit`, or
`Warning: reply rejected by this host: <reason>` when the chunks
do not verify, with a reason as for an output. The preview the message
carries then prints in their place.

`result` writes each output that [verifies](a2a-extension-v1.md#inputs-and-outputs)
against the result, at its relative path beneath the outputs directory, and
lists it in the OUTPUT table with its path and size in bytes; `--format json`
adds its SHA-256. Under the table, `changes.patch` adds
`next: git am <path>`, and `changes.bundle` `next: git fetch <path> HEAD`.
`result` also records each verified output, its name, absolute path, size
and SHA-256, in the run's local record, wherever `--outputs-dir` puts it,
for [`submit --continue`](#wherry-host-submit); a `result` that cannot
record them lists them all the same, since the files are written,
then fails with `record outputs`. A later `result` merges the outputs it
collects into the record by name: each replaces the entry of its name, and
an entry it could not collect again stays, so a `result` into another
directory after the run's S3 outputs are deleted from the bucket keeps them
recorded where the first `result` wrote them.

For a run submitted with `--git .`, or a `--continue` of one, `result` also
fetches the bundle into that repository, whose top level the run's record
holds, as the branch `wherry/<run>`, and prints
`next: git merge wherry/<run>` in place of the
`git fetch` line; `<run>` is the run whose bundle it is, the last of a
resubmitted run's replacements. The working tree, the index and `HEAD` are
untouched, and `git merge wherry/<run>`, from any directory of that
repository, is the next step. The fetch is
`git -c fetch.fsckObjects=true -c maintenance.auto=false fetch --no-tags
--no-recurse-submodules <path> <head>:refs/heads/wherry/<run>`, `<head>` the
commit the bundle's header names, run as
[`--git .`](#wherry-host-submit) runs git, with the repository alone as a
safe directory, no repository above it found and no transport but `file`,
so it imports that one commit or nothing, wherever a `url.<base>.insteadOf`
in the repository's configuration sends the path, fetches nothing for a
submodule or a tag, and runs no hook; the branch is then read back and must
name `<head>`. It turns `fetch.fsckObjects` on over a repository's
`fetch.fsckObjects=false`; the check honours the repository's own
`fetch.fsck.<msg-id>` and `fetch.fsck.skipList` exceptions, which no
command line setting covers. `result` holds the run's local lock from the
check before the fetch to the one after, so two `result` calls for one run
take turns. A `wherry/<run>` that exists is created once and never
moved: at the bundle's head there is nothing to do, and `result` prints the
same line; at any other commit, an ancestor of the head included, it is left
and `result` prints the result line `not_fetched: exists` and the
`next: git fetch <path> HEAD` line, and exits as it would have. Any other
failure prints the same lines with its reason, `no git` (none on `PATH`, or older than 2.45), `no repository` (the
recorded directory gone, or no longer a repository), `git refused` (a
prerequisite the repository lacks, a corrupt object, a rewritten path),
`unreadable bundle`, `wrong commit` (the branch the fetch made named another
commit, and was deleted) or `timeout` (the fetch, its checks included, did
not end within 10 minutes), never git's output; the collect still succeeds,
and the bundle at `<path>` is fetched by hand. A refused fetch may leave
unreferenced objects in the repository, which `git gc` removes. A run
submitted with `--git <url>` records no repository, and `result` prints the
`git fetch` line alone.
No expected output takes the name `reply.txt`, and a file of that name the
agent leaves is listed as not returned, `rejected: reserved name`.

`result` reads the run's statuses and result from the tenant feed, and its
output chunks from the tenant's transcript topic, from the first offset at
or after one minute before the append time of the run's earliest echo on
the feed. Once it sees a terminal status, it reads the transcript topic to
its last stable offset, and waits until that reaches the high watermark it
lists after it sees the terminal, before it writes the outputs.

It prints `Warning: output <name> not returned: <reason>` on standard error for each
output the result lists as not returned and each one that fails
verification. A write never leaves the outputs directory, whatever links
it holds.

`result` first checks the result's output lists as a whole, before it writes
anything: at most 256 names, each returned name valid, unreserved and listed
once, none an ancestor of another, and each S3 output at its key with a
lowercase hash and a size within 5 GiB. A result that fails this is refused
whole, with `output result not returned: rejected by this host: <reason>`.
It then downloads each S3 output the result lists with the host's storage
credential, to the same place, and prints it as it prints any output. It
downloads only at the key `wherry/<tenant>/<run>/outputs/<name>`, and writes
the file only when its bytes match the listed size and SHA-256; a file
already there that matches is kept. Once the run is terminal and every
listed S3 output has verified, `result` deletes every object under
`wherry/<tenant>/<run>/` in the pool's bucket, inputs included and whether
or not the result listed it, for every run the host issued a policy for. A
run that ends while no `result` runs keeps them until a `result` on it or
the bucket's lifecycle rule removes them.

A run this host submitted whose `task_started_by` passes with no status from
a receiver can never start. `result` then collects nothing, prints the
Key/Value block with the run's state and any pending cancel as a `cancel`
row, and exits at once with status 1 and
`not started by task_started_by (<time>): no receiver claimed the task; now: <reason>`,
with the [waiting reason](#why-a-run-waits) as of the call.
`task_started_by` comes from this host's record of the submission, so
`result` on another host of the tenant waits for its timeout.

When the wait ends with the run still going, `result` prints the Key/Value
block with the state as last seen, and, while no receiver has reported a
status, the waiting reason as a `waiting` row and any pending cancel as a
`cancel` row, then exits with status 6 and `not ended by <time>`, the time
the wait ended; under `--format json` the object's `message` begins with
that text. For a resubmitted run they are the last replacement's, the run
`cancel` names.

A run this host submitted that ends with the wherry event `key-lost` before
its `task_started_by` never started: its pool key was lost
([Lost pool keys](concepts.md#lost-pool-keys)). `result` resubmits it under a
new run ID, or produces the replacement this host already stored, and
follows the replacement to its outcome, through every later replacement. A
run cancelled before its resubmission is not resubmitted. It prints one line
on standard error per replacement:

```
Warning: <run> resubmitted as <run>
```

The result, outputs and exit code are those of the last run followed, and
the default outputs directory is that run's. `result` refuses a chain of
replacements that names a run twice. When the resubmission fails, for
example on a suspended pool or a pool whose current snapshot is missing or
not authorised, `result`
exits with status 1 and
`result <id>: run <id> lost its pool key and is resubmittable until <time>; resubmitting it failed: <error>`.

#### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | the run ended `task_state_completed` and its outputs were written |
| 1 | `result` could not wait or collect: usage, run not found, broker unreachable, outputs not written or failing verification, `task_started_by` passed unclaimed |
| 2 | the run ended `task_state_failed` |
| 3 | the run ended `task_state_canceled` |
| 4 | the run ended `task_state_rejected` |
| 6 | `--timeout`, or the default bound `submit --wait` shares, passed with the run still going; the error is `not ended by <time>`, the time the wait ended |

For codes 2 to 4 the error is `run ended in <state>`, the state lower-cased.
A run that ends in any other state but `task_state_completed` exits 1 with
the same error.

### `wherry host status [<run-id>]`

Reads the latest verified state of a run without waiting. With `<run-id>` it
prints a Key/Value block:

```
Key      Value
---      -----
run      <run>
state    task_state_working
pool     acme-agents
model    claude-sonnet-5-5
updated  2026-12-01T16:05:12Z
message  running the test suite
```

`state` is the A2A task state lower-cased, `task_state_submitted` until a
receiver reports one. `model` appears when the run's placement names one,
`updated` is the time of the latest status, and `message`, last, is the
status message, one line per part. While no receiver has reported a status
of a run this host submitted, a `waiting` row holds the
[waiting reason](#why-a-run-waits); once its `task_started_by` passed, an
`unclaimed` row holds
`not started by task_started_by (<time>): no receiver claimed the task; now: <reason>`.
A pending cancel adds `cancel  requested <time>; applies when a receiver claims the task`.

Without `<run-id>` it prints one row per run, latest update first, and
`No runs` on standard error when there are none:

```
RUN        POOL         MODEL              STATE
<run>      acme-agents  claude-sonnet-5-5  task_state_working
```

`--format json` prints the [MCP `status` tool](mcp.md)'s result, with or
without `<run-id>`: `runs`, an array with one object per run, and
`skipped`, the records that failed verification, omitted when 0. Each run has:

| Member | Type | Description |
| --- | --- | --- |
| `run` | string | the run's ID |
| `pool` | string | its pool |
| `state` | string | the state as the enum, such as `TASK_STATE_WORKING` |
| `model` | string | the model its placement names; omitted with none |
| `message` | string | the status message, or the waiting, unclaimed and cancel notes joined by `; `; omitted with none |
| `updated` | string | RFC 3339 time of the latest status, else of the submission or echo |
| `redacted` | object | redaction markers in the message, a count per name; omitted with none |
| `replaced_by` | string | the run that resubmits this one; omitted otherwise |

The list holds the runs in this host's records in `state_dir` and the runs
a receiver echoed on the tenant feed, which include runs from the tenant's
other hosts. A run's update time is that of its latest status. While it has
none, the time is this host's submission of the run when its record holds
one, else the Kafka timestamp of the run's echo. A record in `state_dir`
that does not decode counts as skipped, and its run is listed only through
its echo.

A run that ended with the wherry event `key-lost` before its
`task_started_by` shows `task_state_failed` with
`cannot be opened: the pool's custodian changed and its key was lost`.
`status`, with or without `<run-id>`, resubmits such a run of this host under
a new run ID, as `submit` does. With `<run-id>`, a `replaced_by` row then
names the replacement's run ID. `wherry status` with that ID
reads the replacement, and `wherry result` on either run follows it to its
outcome.

`status` exits with status 0 whenever it reads a state, whatever the
state. It fails when the run is not found or the read fails.

#### Why a run waits

For a run this host submitted that no receiver has reported a status of, the
host says why it waits, from its record of the run's pool and signature topic
and the live advertisements of the pool's receivers. It reads them at each
call and stores nothing, so the reason is as of the call. A receiver
advertises every 30 seconds and its advertisement counts as live for 120
seconds, so the numbers can be up to 120 seconds old. The reason is
the first of:

| Reason | When |
| --- | --- |
| `queued: pool <pool> is suspended` | the pool is suspended |
| `no live profile offers the run's signature` | no live receiver offers a profile on the run's signature topic |
| `queued: <profile> on <receiver> advertises room` | a profile on the topic has a free replica and its receiver is claiming; the claim is pending, one per profile with room, comma-separated |
| `queued: <profile> on <receiver> <in_flight>/<replicas> in flight` or `queued: <receiver> is not claiming (<gated>)` | every profile on the topic is full or its receiver claims nothing; one per profile or receiver, comma-separated |

`<gated>` is why a receiver claims no task: `suspended`, `no_ready_offer` (no
profile is ready), `pending_run` (a run it holds is waiting for its platform
to place it), or `draining` (it stopped claiming, after a configuration
change or a stop, while its held runs finish). Past `task_started_by` the
reason follows `now:` without `queued: `, as in
`not started by task_started_by (2026-11-12T10:00:00Z): no receiver claimed the task; now: claude on nomad-1 1/1 in flight`.
It describes the advertisements at the time of the call. They may differ from
those when the bound passed.

### `wherry host events <run-id>`

Prints a run's verified history: a row per status, one per event ID, in
feed order, then, after a blank line, a row per attempt with its transcript
chunk count. An attempt's terminal status carries its count. For an attempt
with no terminal status, running or released without one, `events` counts
its chunks on the tenant's transcript topic.

```
ATTEMPT  KIND    STATE               RECEIVER  TIME                  MESSAGE
1        status  task_state_working  r1        2026-12-01T16:05:12Z  running the test suite

ATTEMPT  CHUNKS
1        4
```

MESSAGE is the status's message, its lines joined by spaces, `-` when it has
none, with each redaction marker shown as `wherry status` shows it.
`--format json` prints the [MCP `events` tool](mcp.md)'s result:

| Member | Type | Description |
| --- | --- | --- |
| `run` | string | the run's ID |
| `events` | array of objects | one `{attempt, kind, state, receiver, time, message}` per status, `attempt` an integer, `state` as the enum and `message` omitted with none |
| `chunks` | array of objects | one `{attempt, chunks}` per attempt, both integers |
| `redacted` | object | redaction markers in the messages, a count per name; omitted with none |
| `skipped` | integer | the records that failed verification; omitted when 0 |

### `wherry host logs <run-id>`

Prints a run's transcript: each line of the agent's standard output, in
output order, as the receiver redacted it. The lines are those the run's
highest delivery attempt published, and, before its first line, those of
the highest earlier attempt that has them, as
[Chunk](a2a-extension-v1.md#chunk) specifies. `logs` is read-only.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--follow` | off | print lines as the agent prints them, until the run ends |

`logs` reads the lines from the tenant's transcript topic, from the
first offset at or after one minute before the append time of the run's
earliest echo on the tenant feed. Once the feed holds the run's terminal status, it reads the
transcript topic to its last stable offset, and waits until that reaches the
high watermark it lists after it sees the terminal, before it prints.
Without `--follow`, it prints the lines the topic holds and exits.

With `--follow`, `logs` follows the tenant's transcript topic with one consumer
from the run's echo, so each line prints as it is written, once and in
order. When the run reaches a terminal status, it reads the transcript
topic to the high watermark as above, prints the lines it has not printed,
and exits with status 0.

A run that ended with the wherry event `key-lost` never started, so it has
no transcript. `logs --follow` resubmits such a run of this host, as `submit`
does. The replacement's lines are under its own run ID, which
`wherry status <run-id>` prints in its `replaced_by` row.

`logs` prints every line; a range comes from the shell, as in
`wherry logs <id> | sed -n '101,200p'`.

`logs` shows a Claude stream-json transcript without each thinking
block's `signature` and without `system` lines of subtype `thinking_tokens`.
The transcript topic keeps both. A line it drops a signature from is
re-encoded compact with its members sorted and escapes resolved; a line
that does not decode is shown as published.

A line that is not UTF-8 prints as its bytes. For a line over 512 KiB, which
the receiver did not store, it prints `Warning: line at offset <seq> not
stored (sha256 <hex>, <bytes> bytes)` on standard error. Each redaction marker reads
`[redacted:<name>]`, and `Warning: <name> redacted <n> times` on standard error counts
the markers in every line of the transcript. The transcript grows while the agent
runs. `logs` takes no `--format`: its lines are the agent's output, which
wherry prints as they are.

`result`, `status`, `events`, `logs` and `cancel`
find a run from this host's record of it in `state_dir`, or from a receiver's
echo on the tenant feed. They fail with `run not found` when there is neither.

### `wherry host mcp`

Serves the [MCP tools](mcp.md) over stdio, logging to standard error.
The packaged MCP launch uses `["host", "mcp"]` and the default configuration path.
A server that runs `wherry host mcp --config-file <file>` uses another, as
[Harness integration](operations-hosts.md#harness-integration) shows.
A broker certificate the connection does not trust fails each tool call
with `UNAVAILABLE` and logs the explanation [`wherry host init`](#wherry-host-init)
gives, naming the trust store and `ca_cert` in the configuration. A certificate rotated after the server connected
logs Go's x509 error alone; a restart rereads the bundle.

## Version command

### `wherry version`

```sh
wherry version [--format json|yaml]
```

Prints the binary's release as `version=<release>` and its commit as
`revision=<commit>`, each on its own line. A release build's release is its
git tag, such as `v<version>`. A build from an untagged commit prints a Go
pseudo-version, and a build without git information prints `(devel)` and an
empty revision. A build from a working tree with uncommitted changes adds
`modified=true`. It reads no configuration. Scripts that guard on the
release read the `version=` line. `--format json` prints, its fields open to
change in any release:

| Member | Type | Description |
| --- | --- | --- |
| `version` | string | the release |
| `revision` | string | the commit |
| `modified` | boolean | true for a build with uncommitted changes |
