# Host operations

## Enrol a host

1. Ask your operator to create your tenant and entitle it to a pool.
2. Ask for a host bundle from `wherry operator add --tenant <tenant> --host <host>`.
   Your machine trusts the broker's certificate through its trust store, or through `ca_cert`, which
   `host init --ca-cert` writes ([Broker and S3 trust](security.md#broker-and-s3-trust)).
3. Run `wherry host init <host>.bundle`. It files a request for a Kafka
   password of the host's own and prints `request=<id> sent`. A script reads
   the ID from `wherry host init <host>.bundle --format json` as `request`.
4. Ask your operator to approve the request. Until then the host logs in with
   the bundle's password; the first command after the approval prints
   `request=<id> approved` on standard error.
5. Set the catalog variables its table's rows name where submits run, and
   configure a source for each credential it asks about.
6. Run `wherry host receivers` to check your access.

A bundle the operator rewrote with `rotate --storage` is of the same
enrolment: `wherry host init` takes its broker address and storage keys, keeps
the host's own password and any pending request, and files nothing. A bundle
from `wherry operator revoke` is a new enrolment: `host init` installs it
whole, drops any pending request and files a new one. When `host init` stops
after installing a new bundle and before filing, run `wherry host rotate
--scram`.

[Set up a host](install-host.md) gives a complete example.

## Rotate a key

A rotation replaces a host's or receiver's signing key and keeps its name.
A pool's key custodian rotates the pool key itself, daily
([Rotation](concepts.md#rotation)); a suspected pool key calls for
[Respond to a compromised receiver or pool key](operations-operator.md#respond-to-a-compromised-receiver-or-pool-key).
Readers keep verifying the feed and transcript records the old key signed
before the rotation. For a key that may be compromised, remove the host or
receiver instead
([Revoke a host or receiver](operations-operator.md#revoke-a-host-or-receiver)).

For a host:

1. Wait for the runs the host submitted to end. `wherry status` lists them.
2. Stop every other wherry process of the host, such as the MCP server and
   any `wherry result`. They hold the old key.
3. Run the rotation:

   ```sh
   wherry host rotate --key
   ```

   It prints:

   ```text
   key_id=<new key id> rotated
     old_key_id: <old key id>
   ```

   It refuses while a run the host submitted has not ended, and names the run.

For receiver keys, follow [Receiver key rotation](operations-receivers.md#rotate-a-receiver-key).

A rotation writes the new key beside the old one, as `<host_key>.next` or
`signing.key.next`, before it publishes anything. When a rotation stops
part way, the next host command, or the receiver's next start, settles the
`.next` file from the key topic: it keeps the new key when the topic names
it current and removes the `.next` file when the topic still names the old
key. Leave the `.next` file in place; removing it by hand after the
rotation was published loses the key.

## Rotate the Kafka password

A host's Kafka password is one it generates and keeps; the operator approves
each new one, and no password passes between you.

1. Run the rotation:

   ```sh
   wherry host rotate --scram
   ```

   It writes the new password and the signed request to `scram.next` beside
   the bundle and sends the request, printing `request=<id> sent`. Run it
   again while the request is pending and it sends the same request, printing
   `request=<id> resent`.

2. Ask your operator to approve the request.

3. Your next command after the approval writes the password into the bundle,
   removes `scram.next` and prints `request=<id> approved` on standard error. A
   rejected or expired request is removed the same way, printing
   `request=<id> rejected` or `request=<id> expired`; run the rotation again for
   a new one.

4. Restart any running `wherry host mcp`. It logs in with the password its
   bundle held when it started, so after the approval it fails at its next
   re-authentication, with a tool error saying to restart it.

After `wherry host rotate --key`, the pending request is signed with the old
key and the operator cannot approve it: run `wherry host rotate --scram` to
send it again under the new key.

Leave `scram.next` and `scram.lock` in place. `scram.next` holds the requested
password until the bundle does, and `scram.lock` keeps two wherry processes of
the host from changing the files at once. A command that stops at any point
leaves the files for the next one to go on from: a request that was written
and not sent is sent by the next `wherry host rotate --scram`.

A command logs in on the bundle's broker alone. Brokers apply an approved
password in turn, so right after an approval another broker can still refuse
the password the host now uses, and the command fails on that broker: the
client does not retry it
([An upsert the broker makes later](security.md#an-upsert-the-broker-makes-later)).
Run the command again once that broker has applied the password.

| Message | Meaning | Next step |
| --- | --- | --- |
| `no credential ID is recorded for this host; ask the operator to revoke and re-enrol it` | The host was enrolled before host credential rotation. | Ask the operator to run `wherry operator revoke` for the host, then run `wherry host init` with the new bundle. |
| `request=<id> approving` | The command connected with the requested password while the operator's approval is under way. | Nothing: the command goes on, and a later one uses the password once the approval is recorded. |
| an MCP tool error, `the broker refused this host's password; if an operator approved a new credential for this host, restart this MCP server, which reads the bundle when it starts` | `wherry host mcp` still has the password from before the approval. | Restart `wherry host mcp`. |
| `neither the bundle password nor the requested one is accepted; ask the operator to revoke and re-enrol this host` | The broker holds a password the host does not have. | Ask the operator to revoke the host's password, then run `wherry host init` with the new bundle. |
| `could not read wherry.operator within 30s; nothing was changed` | The broker did not answer in time. | Run the command again. |
| `broker <id> at <host:port> refused this host's password; a broker refuses a credential an operator has just approved until it has applied it: run the command again` | That broker has not yet applied the password the operator just approved. | Run the command again. |

## Replace a lost key

A host or receiver key cannot be recovered or re-registered.

- A host whose `host_key` is lost fails `wherry host init` with
  `host key topic holds another key`.
- A receiver whose state directory is lost fails at start with
  `receiver key topic holds another key than the state directory`.

Remove it with `wherry operator remove`, then add a host or receiver under a
new name.

## Inputs and outputs

A run's outputs hold its `output_limit` in 256 entries at most. The broker's
record limit and each plugin profile's declared limit bound a task's inline input
files, as [`wherry submit`](commands.md#wherry-host-submit) describes; a plugin
declares each profile's limit through `InlineLimit`, and the receiver keeps
the plugin's dispatch check as a backstop.

The agent creates `WHERRY_OUTPUT_DIR` when it writes its first output.
Outputs are collected once the job ends and is stopped, whatever its exit
and whatever outcome the agent reports. A run that ends before its job does,
by timeout or otherwise, returns none.

## S3 storage

A pool can carry inputs and outputs of up to 5 GiB each through an
S3-compatible bucket, the [S3 lane](a2a-extension-v1.md#s3-inputs-and-outputs).
wherry administers no bucket: the operator creates it, sets its lifecycle
rule, issues each tenant's credential and names the endpoint in the pool's
terms. Any store that speaks S3 with SigV4 presigned URLs and path-style
addressing serves, such as Ceph RGW, NooBaa or MinIO.

1. Create one long-lived bucket with the store's default server-side
   encryption, store-managed or KMS. Every run's objects live under
   `wherry/<tenant>/<run>/` in it. Set a quota and a lifecycle rule on it
   ([Tenants](operations-operator.md#add-tenants-and-hosts)): a receiver's upload policy
   covers the run's whole output prefix. It is not limited to named objects.

2. Name it in the pool's [terms](configuration-operator.md#pool-terms). The endpoint is
   `https://` and the host, with `:port` when it is not 443, and no path.
   wherry refuses a plain `http` endpoint except on the literal loopback
   hosts the [pool terms](configuration-operator.md#pool-terms) name.

   ```yaml
   storage:
     endpoint: https://s3.example.com
     bucket: wherry
   ```

3. Give each tenant's hosts a credential that reaches only that tenant's
   prefix: read, write and delete objects under `wherry/<tenant>/`, and list
   the bucket under that prefix, which `result` uses at the end of a
   run. A bucket policy for tenant `alice`, whose principal syntax varies by
   store (Ceph RGW names a user `arn:aws:iam:::user/<uid>`):

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {"Effect": "Allow", "Principal": {"AWS": ["arn:aws:iam:::user/wherry-alice"]},
        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
        "Resource": ["arn:aws:s3:::wherry/wherry/alice/*"]},
       {"Effect": "Allow", "Principal": {"AWS": ["arn:aws:iam:::user/wherry-alice"]},
        "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::wherry"],
        "Condition": {"StringLike": {"s3:prefix": ["wherry/alice/*"]}}}
     ]
   }
   ```

   ```sh
   aws s3api put-bucket-policy --endpoint-url https://s3.example.com --bucket wherry --policy file://alice.json
   ```

   Record the pair once with
   [`wherry operator storage --tenant alice`](commands.md#wherry-operator-storage),
   from its masked prompts or piped in with `-`. It lives in the operator's
   working directory, and every host bundle of the tenant carries it: the
   host's user installs the bundle with `wherry host init`, which asks
   nothing about storage, and the host uses the pair for every entitled
   pool with storage. Hosts added before the pair was recorded get it from
   `wherry operator rotate --tenant alice --host <host> --storage` and the redistributed
   bundle. To change the pair, follow
   [Rotate a tenant's storage keys](runbooks.md#rotate-a-tenant-s-storage-keys).

   A host whose pools are on different stores maps a pool to credentials
   of its own under `storage` in its
   [configuration](configuration-host.md#client-configuration), which win
   over the bundle's pair for that pool; on a bundle without a pair,
   `wherry host init` asks once for an access key source and a secret key
   source and maps every entitled pool with storage and no mapping yet to
   them, under the names `s3-access-key` and `s3-secret-key`, numbered when
   taken:

   ```yaml
   credentials:
     s3-access-key:
       file: ~/.config/wherry/credentials/s3-access-key
     s3-secret-key:
       command: [op, read, "op://wherry/s3/secret-key"]
   storage:
     acme-agents:
       access_key: s3-access-key
       secret_key: s3-secret-key
   ```

   Receivers and agents never hold the S3 credential; receivers get a presigned GET per input
   until the run's `task_started_by` plus 15 minutes, 7 days at most, and one POST policy per run for
   its output prefix until its `task_ended_by` plus 10 minutes.

4. Set a lifecycle rule that expires `wherry/` after a period longer than
   any run: the host deletes a run's objects when it sees the run end with
   every output verified, and the rule removes what no host saw finish.

   ```json
   {"Rules": [{"ID": "wherry-backstop", "Status": "Enabled", "Filter": {"Prefix": "wherry/"}, "Expiration": {"Days": 7}}]}
   ```

   ```sh
   aws s3api put-bucket-lifecycle-configuration --endpoint-url https://s3.example.com --bucket wherry --lifecycle-configuration file://lifecycle.json
   ```

5. Let the parties reach the endpoint and trust its certificate: hosts,
   which upload, download and delete, and receivers, which upload outputs,
   each through its machine's trust store plus the `ca_cert` of its
   configuration ([Broker and S3 trust](security.md#broker-and-s3-trust));
   and every platform node that fetches inputs, under its own trust, since a
   plugin fetches them, for the
   Nomad plugin each Nomad client, whose artifact fetcher uses the system
   roots. Agent jobs do not reach the endpoint themselves; see
   [Agent network reach](#agent-network-reach).

The [Nomad plugin](https://github.com/benemon/wherry-plugins/tree/main/nomad#s3-inputs)
states how Nomad fetches an input, where its presigned GET is visible, and
the limits to set on the Nomad clients. The receiver's upload follows no
redirect.

## Git repositories

A task can name a repository for its agent to clone:

```sh
wherry submit --prompt "Fix the failing test" \
  --git https://github.com/acme/app.git@main --git-changes patch
```

Without `@<ref>`, the task carries the commit the remote's default branch
holds when `submit` runs. `--git .` sends the repository you are working in:
its `origin` at the commit checked out, which must be on the remote, pushed
or already there, or `submit` refuses it naming the branch to push. Both
forms run `git` on the host, isolated from its configuration and
environment, and nothing is written to your repository; the
[command](commands.md#wherry-host-submit) gives the parsing rule, the checks
and the credentials `git ls-remote` uses.

The host's `git` configuration gives the clone its credential and, for
`ssh`, its host key:

```yaml
git:
  - url: https://github.com/acme/
    credential: github-token
  - url: ssh://git@gitlab.example/
    credential: deploy-key
    host_key: ~/.config/wherry/known_hosts/gitlab
```

`submit` matches the remote, with a `user@host:path` remote written as
`ssh://user@host/path`, against the entries' URLs and takes the entry whose
URL is its longest prefix. The entry's credential joins the task as a task
credential in the file `git-credential` of the credentials directory, and
its `host_key` file becomes the task's host key. A remote under no entry
clones anonymously, and an `ssh` remote under none is refused for want of
a host key. The URL prefix is the credential's scope: every task cloning
under it receives that credential, so end each URL with `/` and keep it as
narrow as the token. Loading the configuration checks that each entry's
credential has a source and its `host_key` is a readable file. A task
credential of the entry's credential name is refused.

The agent runs `git` itself, from its image or host, with the commands the
prompt gives it; the receiver and the plugin run no git, and the host runs
it only for `--git .` and a remote without `@<ref>`. The
[extension](a2a-extension-v1.md#git-input) defines the remote, ref and path
rules and the commands. For the agent to follow them:

- The image or host has `git` 2.30 or later, a shell, and `ssh` for `ssh`
  remotes. The prompt asks the agent to stop and report an older `git`.
- The agent may run `git` commands. Every command the prompt gives starts with
  `git`, so for Claude Code
  [`Bash(git:*)`](https://docs.anthropic.com/en/docs/claude-code/iam) in its
  allowed tools covers them, along with whatever else the task runs. Since
  `git` can run any command, the rule lets the agent run any command.

Allow the hosts a pool's tasks may clone from with `vcs` in its
[terms](configuration-operator.md#pool-terms):

```yaml
vcs:
  - github.com
  - git.example.com:2222
```

`submit` refuses a remote outside the VCS hosts before it
publishes, and receivers reject one at admission.

VCS hosts limit what wherry accepts. The agent runs commands, and it can
reach any host its network allows. Enforce where agents connect with the
platform's egress policy ([Agent network reach](#agent-network-reach)),
and treat `vcs` as the check that a task names an allowed repository.

The clone's commands keep the credential for the remote's host. No
template seeds the clone. They reset
the credential helpers, so no helper of the image or host is asked for the
token or stores it; the clone's helper answers only for the remote's
scheme, host and port. They refuse HTTP redirects, so the remote must be
the repository's current URL, verify certificates, and allow only the
remote's protocol. `ssh`
reads no configuration file, uses no agent and no identity but the
credential, and trusts only the task's host key.

A plugin gives the agent an environment in which `git` reads no system or
global configuration and no configuration from the environment, uses no
template, never prompts, and traces nothing, since those could rewrite the
remote to another host or record the token. The agent has no global `git`
identity; the clone sets `user.name` to `wherry` and `user.email` to
`wherry@invalid`.

Some variables no value switches off: `GIT_SSH`, `GIT_SSH_COMMAND` and
`GIT_SSH_VARIANT` replace the clone's `ssh` command, `GIT_DIR`,
`GIT_WORK_TREE`, `GIT_COMMON_DIR`, `GIT_INDEX_FILE`, `GIT_OBJECT_DIRECTORY`
and `GIT_ALTERNATE_OBJECT_DIRECTORIES` retarget the repository a command
works on,
`GIT_EXEC_PATH` chooses the programs `git` runs, `GIT_SSL_NO_VERIFY`
disables certificate checks, and `GIT_CURL_VERBOSE` traces requests, with
the Authorization header redacted. A plugin removes them only from the
environment it configures, and cannot remove what the platform or the image
sets. Each plugin's agent environment section says how to keep them out:
[Nomad](https://github.com/benemon/wherry-plugins/tree/main/nomad#agent-environment),
[Kubernetes](https://github.com/benemon/wherry-plugins/tree/main/kubernetes#agent-environment)
and [systemd](https://github.com/benemon/wherry-plugins/tree/main/systemd#agent-environment).

The CA and proxy settings stay yours: `GIT_SSL_CAINFO`, `SSL_CERT_FILE`,
`HTTPS_PROXY` and the like reach `git` as the image or platform sets them.

Start the agent's harness in a directory above the checkout. A harness
loads the project settings of the directory it starts in: Claude Code in
print mode runs that project's hooks and MCP servers without a trust prompt
([Claude Code settings](https://docs.anthropic.com/en/docs/claude-code/settings)).
A harness started in a cloned repository would run its hooks with the
agent's credential in reach. The start directory is the plugin profile's to set: on Nomad, a runtime
command such as `cd /local && exec claude ...` starts the harness in the task
directory, and the clone lands below it.

The isolation protects a cooperative agent from the configuration around it.
An agent that runs commands, including
through an allow rule such as
[`Bash(git:*)`](https://docs.anthropic.com/en/docs/claude-code/iam)
(`git -c alias.x='!cmd'` runs any command), can undo every one of these
settings. A hostile or prompt-injected agent holds whatever credentials the
parent sent, and what it can do with them is bounded by their scope and
lifetime and the platform's egress policy. The receiver redacts delivered values
from the transcript, statuses and reply, but returns output files as the agent
wrote them.

The host's configuration supplies least privilege; wherry passes the
credential as a file and checks the host:

- For `https`, a short-lived token for one repository, such as a GitHub App
  installation token. The credential helper answers with the user name
  `x-access-token`, which installation tokens require.
- For `ssh`, a deploy key for the repository, created for the run and removed
  afterwards where the forge allows it, and the forge's host key from a source
  you trust, named by the git entry's `host_key`. Every entry must name the remote's
  host, or `[host]:port` for a port other than 22; hashed entries, and entries
  with a wildcard pattern even beside the host, are refused. `ssh` checks the
  host key strictly and ignores every other `known_hosts`.
- A public repository needs no credential.

With `--git`, the agent returns its commits as `changes.bundle`, or as
`changes.patch` with `--git-changes patch`, which `result` writes like any
output, and the parent applies them with its own credentials;
`--git-changes none` asks for neither. A run that commits nothing returns no
changes file and completes all the same. `result` prints the next step under
its OUTPUT table on standard output:

```
  next: git am /home/me/.local/state/wherry/runs/run-.../outputs/changes.patch
```

On a pool with storage, a bundle over the pool's output limit returns
through the pool's bucket by itself.

For a run submitted with `--git .`, `result`, and `submit --wait`, fetch the
bundle into the repository `submit` read, as the branch `wherry/<run>`,
leaving the working tree, the index and `HEAD` as they are, and print the
next step under the OUTPUT table:

```
  next: git merge wherry/run-...
```

Review the branch, merge it, and delete it. The branch is never moved: a
`wherry/<run>` at another commit is left, with `not_fetched: exists` and
`next: git fetch <path> HEAD`, and so is a
repository that is gone or a bundle git refuses, each with its reason, while
the bundle stays at its output path
([`result`](commands.md#wherry-host-result-run-id)). The fetch runs in the
foreground of `result`, indexing the bundle with its object checks, for up
to 10 minutes, `not_fetched: timeout` past them; a refused fetch may leave
unreferenced objects in `.git/objects`, which `git gc` removes. The MCP
`result` tool and `submit` with `wait` report the same in `fetched_ref` and
`not_fetched`.
To
build on a run's commits in a new run, `wherry host submit --continue <run-id>`
reuses its repository and continues from the `changes.bundle` that `result`
collected; each round carries the base bundle through the pool's bucket, so
the pool needs storage and the host a storage credential for it
([`submit`](commands.md#wherry-host-submit)). A continuation of a `--git .`
run is fetched into its own `wherry/<run>` in the same repository.

A run without a git input continues too: `--continue <run-id>` delivers the
outputs `result` collected for it as the inputs `previous/<name>`, read from
where `result` wrote them and checked against the size and SHA-256 it
recorded, with the run's context. Run `result` first, keep its outputs
where it wrote them until the next round is submitted, and name no input of
your own under `previous/`. The previous prompt and reply do not travel: ask
for `reply.txt` as an output when the next round needs the reply. The MCP
`submit` tool's `continue` does the same, reading the outputs as the host
wherever `result` wrote them.

The agent pushes only when the prompt asks it to and the credential allows
it, and then only to the branch `wherry/<run>`; verify the commit it
reports at that branch before trusting it, and delete the branch after.
Forge rules that confine the credential's pushes to `wherry/*` make that
the only branch it can write.

`ssh` refuses a private key that others can read when the agent's user
owns the file, so the owner and mode a plugin gives credential files decide
whether a deploy key works; the
[Nomad plugin](https://github.com/benemon/wherry-plugins/tree/main/nomad#agent-jobs)
says what it gives.

## Agent network reach

An agent runs commands, so it can connect to any host its network allows. The
pool's `vcs` and `storage` bound what a task names; the platform's egress
policy bounds where its agent connects. Give agent jobs a policy that:

- denies the control plane: the Nomad servers and clients, Consul, Vault,
  the Kafka brokers, the Kubernetes API, and cloud metadata addresses such
  as `169.254.169.254` and `fd00:ec2::254`;
- allows DNS, the model API the agent's harness calls (for Claude Code,
  `api.anthropic.com`), and the hosts in the pool's `vcs`;
- denies everything else.

wherry gives the agent no storage URL: none reaches its prompt, its
environment or its files. On Nomad the client fetches S3 inputs before the
task starts, and the receiver uploads the outputs over the limit after the task stops. The
Nomad clients and the receiver hosts need the storage endpoint; agent jobs
do not. The presigned GET is the source of an `artifact` in the agent job,
so an agent that can read its own job can read the URL: keep the Nomad API
out of the agent's reach, as the Nomad plugin's README below says.

Each plugin's README says how its agent jobs reach the network and how to
confine them:
[Nomad](https://github.com/benemon/wherry-plugins/tree/main/nomad#agent-network-reach),
through the task driver's network mode, a node pool for agents and host
firewall rules;
[Kubernetes](https://github.com/benemon/wherry-plugins/tree/main/kubernetes#agent-network-reach),
through a default-deny egress NetworkPolicy; and
[systemd](https://github.com/benemon/wherry-plugins/tree/main/systemd#agent-network-reach),
through `IPAddressDeny=` and `IPAddressAllow=` on `wherry.slice` or nftables
rules.

wherry enforces none of this policy. Restricting agent egress is the
operator's choice, made on the platform. What each party of a deployment
connects to:

| Party | Connects to |
| --- | --- |
| Hosts: `wherry` and `wherry host mcp` | the Kafka brokers' TLS listener; the pool's storage endpoint when the host's configuration has `storage` |
| Receiver hosts: the receiver and its plugins | the Kafka brokers' TLS listener; the platform's API (the Nomad or Kubernetes API, or the local systemd bus); the storage endpoint, to upload S3 outputs and, for the Kubernetes and systemd plugins, fetch S3 inputs |
| Nomad clients | the storage endpoint, to fetch S3 inputs |
| Agent jobs | DNS; the model API the agent's harness calls; the hosts in the pool's `vcs`, for git inputs; and whatever else the task's own work needs |
| Prometheus | each receiver's `metrics_addr` |

Kafka is the hosts' and receivers' alone; agent jobs need no route to the
brokers or to the storage endpoint.

## Harness integration

`wherry host mcp` serves the host operations as MCP tools over stdio. It reads
the client configuration when it starts, and connects to Kafka as one host at
its first tool call.
Every tool call reuses that host and its one tenant-feed follower, and
`result`, `events` and `logs` also read the tenant's transcript topic. While
the connection fails, the server retries it on each tool call.
[MCP tools](mcp.md) lists the tools.

Prerequisites: `wherry` on the harness's `PATH`, and the client
configuration, bundle, host key and credential files readable by the
harness user.

### Codex

Add the [marketplace](https://developers.openai.com/codex/plugins/build/)
and install the plugin with the Codex CLI.

```sh
codex plugin marketplace add benemon/wherry
codex plugin add wherry@wherry
```

For a local checkout, replace the first command with
`codex plugin marketplace add /path/to/wherry`. Check the installation with
`codex plugin list --marketplace wherry` and `codex mcp get wherry`.
Start a new session and ask `$wherry:wherry` to list receivers and available
profiles. This checks the connection without submitting a task.

The packaged server reads the default host configuration. Codex can filter
the environment it passes to stdio servers. For a different configuration,
register an override under the same server name. Check for an existing
override before replacing it.

```sh
codex mcp add wherry -- wherry host mcp --config-file /absolute/path/to/config.yaml
```

Use `codex mcp remove wherry` to remove that override and return to the
packaged server. Restart the session after changing the configuration.

### Claude Code

Add this repository as a [marketplace](https://docs.anthropic.com/en/docs/claude-code/plugins)
and install the plugin.

```sh
claude plugin marketplace add benemon/wherry
claude plugin install wherry@wherry
```

Check the connection with `receivers`. For a different configuration,
set `WHERRY_CONFIG` in the server environment or disable the packaged
server and [register your own](https://docs.anthropic.com/en/docs/claude-code/mcp)
with `claude mcp add wherry -- wherry host mcp --config-file <file>`.

### Shared server and skill

The packaged `plugins/wherry/mcp.json` starts `wherry host mcp`. The server
reads the path in its own `WHERRY_CONFIG` environment variable when set,
otherwise the default path. A plugin update replaces the packaged file.

The server sends an input, or reads a `prompt` given as `@<file>`, only from beneath its input
roots: the client configuration's `input_roots`, or its working directory
when that is unset. Every input root is a directory whose files the harness
can send to remote agents; list only directories meant for that.

`plugins/wherry` packages the server with the `wherry` Agent Skill:

- `plugin.json`, `mcp.json` and `skills/` form an Agent Plugins 1.0 bundle.
- The repository's `.agents/plugins/marketplace.json` lists that bundle for Codex.
- `.claude-plugin/plugin.json` is the Claude Code manifest for the same
  skill and server, and the repository's `.claude-plugin/marketplace.json`
  lists it as the `wherry` marketplace.
- Other harnesses take `mcp.json` and `skills/wherry` directly.

`plugins/AGENTS.snippet.md` covers harnesses without skills, using the CLI.
