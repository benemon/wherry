# Set up a host

Set up your laptop as host `laptop` of tenant `acme`.
Then check that it sees your receiver.
You work on your laptop throughout this page.

## Before you start

On your laptop:

- The `wherry` CLI, as [Install the wherry CLI](install-cli.md) shows.
- The bundle from the hand-off on [Set up the operator](install-operator.md#_4-add-your-laptop).
- Your laptop trusts the broker's certificate through its trust store, or you
  have its CA in `ca.pem` for step 2.
- A Claude Code OAuth token, which `claude setup-token` prints.

## 1. Set the token where submits run

Each credential has three parts:

| Part | What it is | Set by | In this guide |
| --- | --- | --- | --- |
| name | what the pool's terms list, and what the host's `config.yaml` keys a source by | the pool's terms | `claude-code-oauth-token` |
| target | the environment variable or file the agent reads | the pool's terms | the variable `CLAUDE_CODE_OAUTH_TOKEN` |
| source | where this host gets the value: an environment variable, a file or a command | the host's `config.yaml` | the variable `CLAUDE_CODE_OAUTH_TOKEN` where submits run |

The pool's agent `claude-code` has the credential named `claude-code-oauth-token`.
Its target is the variable `CLAUDE_CODE_OAUTH_TOKEN`.
That variable is a [catalog variable](credential-variables.md).
The host reads it from the process that submits, so the configuration needs no entry for it.

Set the variable in the shell you submit from.
Paste the token at the prompt and press Enter:

```sh
printf "Claude Code token: " && read -rs CLAUDE_CODE_OAUTH_TOKEN && export CLAUDE_CODE_OAUTH_TOKEN
```

The variable lasts for this shell session.
When your coding agent submits through the MCP server, the server is the process that submits.
Forward the variable by name in the server's entry in the harness's MCP configuration, as
[Passing variables to an MCP server](configuration-host.md#passing-variables-to-an-mcp-server) shows for each harness.

## 2. Initialise the host

```sh
cd ~
wherry host init laptop.bundle
# With a private CA outside the trust store:
# wherry host init --ca-cert @ca.pem laptop.bundle
rm laptop.bundle
```

`host init` copies the bundle into `~/.config/wherry/`, so you can delete the hand-off copy.
It verifies the broker's certificate against your machine's trust store; a CA the store lacks goes in
`--ca-cert @ca.pem` ([Broker and S3 trust](security.md#broker-and-s3-trust)).
It creates your laptop's signing key and registers it.
On a terminal, it asks by topic: Credentials, Git, Storage, then Summary.
Only topics with missing settings get questions.
It asks nothing for a credential whose target is a catalog variable, so this pool gets no question.
Summary always appears.
After Summary, it prints the key it registered, the configuration, the credential request it sent, and a row per
credential of each agent of each pool your tenant is entitled to:

```
key_id=<key-id> registered
  config: /home/me/.config/wherry/config.yaml
request=<id> sent

POOL         AGENT        READY  CREDENTIAL               TARGET                       SOURCE    STATUS
acme-agents  claude-code  true   claude-code-oauth-token  env:CLAUDE_CODE_OAUTH_TOKEN  variable  ready
```

SOURCE is where this host gets the value: `variable` for a catalog variable read where submits run, `env`, `file` or
`command` for a source in `config.yaml`, `-` for none.
When the variable is unset in the shell that runs `host init`, the agent is not ready and a `doc:` line names
[Credential sources](#credential-sources):

```
key_id=<key-id> registered
  config: /home/me/.config/wherry/config.yaml
request=<id> sent

POOL         AGENT        READY  CREDENTIAL               TARGET                       SOURCE    STATUS
acme-agents  claude-code  false  claude-code-oauth-token  env:CLAUDE_CODE_OAUTH_TOKEN  variable  missing
  doc: https://benemon.github.io/wherry/install-host#credential-sources
```

Set the variable as step 1 shows and run `wherry host init` again.
A rerun keeps every setting and prints the table again; it sends no request, so it prints no `request=` line.
A git host or pool storage with no source prints a `Warning:` line each on stderr, such as
`Warning: git_host=github.com has no source`.

When a topic has questions, use the arrows and Enter to choose, or choose Skip to leave a setting for later.
Ctrl-C ends init with `interrupted`.
When standard input or standard error is not a terminal, init asks nothing and prints the same result.
For scripts, `wherry host init --format json` prints it as one object: `key_id`, `key_action`, `config`, `request` and
`request_action` (when it sent one), `pools` (each `pool`, `agent`, `ready`, `credentials` as
[`host receivers`](commands.md#wherry-host-receivers) lists them, and `doc`) and `missing` (each `kind`, `git_host` or
`storage`, and `name`).

It writes `~/.config/wherry/config.yaml`, which names the bundle:

```yaml
bundle: /home/me/.config/wherry/bundle.yaml
```

### Read the token from a command or a file

To read the token from a keychain or a secret manager, add a `command` source for the credential to
`~/.config/wherry/config.yaml`.
The command runs without a shell at each submit and prints the token to standard output:

```yaml
bundle: /home/me/.config/wherry/bundle.yaml
credentials:
  claude-code-oauth-token:
    command: [your-secret-tool, get, claude-code-oauth-token]
```

To read it from a file, save the token in a file only you can read, without a trailing newline.
The first command removes any old copy, so the new file gets the private mode:

```sh
rm -f ~/claude-oauth-token
(umask 077 && printf "Claude Code token: " && read -rs token && printf %s "$token" > ~/claude-oauth-token)
```

Then name the file as the source:

```yaml
bundle: /home/me/.config/wherry/bundle.yaml
credentials:
  claude-code-oauth-token:
    file: /home/me/claude-oauth-token
```

An entry in `credentials` wins over the variable.
Run `wherry host init` again to see the row for the source: SOURCE `command` with STATUS `unchecked` for a command,
which init never runs, or SOURCE `file` with STATUS `ready` for a file.
[Credential sources](security.md#credential-sources) sets out the rules for each kind of source.

### Credential sources {#credential-sources}

`host init` links here for an agent that is not ready.
Give each credential STATUS `missing` or `unset` a source: set its target variable where submits run when SOURCE is
`variable`, or add an `env`, `file` or `command` source to `config.yaml` as above.
Each catalog agent's own docs say how to get its token or key:

| Agent | Variable | How to get a value |
| --- | --- | --- |
| Claude Code | `CLAUDE_CODE_OAUTH_TOKEN` | [Claude Code authentication](https://code.claude.com/docs/en/authentication) |
| Codex CLI | `CODEX_API_KEY` | [Codex non-interactive mode](https://developers.openai.com/codex/noninteractive) |
| GitHub Copilot CLI | `COPILOT_GITHUB_TOKEN` | [Authenticating with Copilot CLI](https://docs.github.com/en/copilot/how-tos/set-up/install-copilot-cli#authenticating-with-copilot-cli) |
| Cursor CLI | `CURSOR_API_KEY` | [Cursor CLI parameters](https://cursor.com/docs/cli/reference/parameters) |

[Catalog variables](credential-variables.md) lists every variable the host reads.

## 3. Approve the host's credential

On the operator machine, in `wherry-prod/`, list the requests:

```sh
wherry operator list requests
```

It prints a line for your laptop's request:

```text
request=<id> tenant=acme host=laptop kind=scram-sha-512 state=pending
```

Approve the request by its ID within 7 days:

```sh
wherry operator approve <id>
```

## 4. See the receiver

```sh
wherry host receivers
```

```text
RECEIVER  POOL         STATUS  IN_FLIGHT  CAPACITY  READY  AGE  AGENTS       GATED
nomad-1   acme-agents  live    0          1         1/1    4s   claude-code  -
```

This output is the Nomad receiver's.
The receiver name follows your receiver page.
READY counts the profiles the receiver's live advertisement offers, of all its profiles; AGE is the advertisement's age.
`wherry host receivers --format json` adds each profile's plugin, labels and models, and each credential with its target
and status: `ready` means this host has a value for the credential, `missing` that this shell has no
`CLAUDE_CODE_OAUTH_TOKEN` and the configuration names no source.

## Check that it worked

- `wherry host init` prints `acme-agents  claude-code  true` in its table.
- `wherry host receivers` shows your receiver as `live`, with READY `1/1`.

Next, [run a first task](install-first-task.md).
