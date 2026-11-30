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
After Summary, it prints one ready line per agent of each pool your tenant is entitled to:

```
request <id> sent
Summary  1 of 1
Host key <key-id> registered
Wrote /home/me/.config/wherry/config.yaml
pool acme-agents agent claude-code: ready; claude-code-oauth-token from CLAUDE_CODE_OAUTH_TOKEN
```

The ready line names each credential's source.
When the variable is unset in the shell that runs `host init`, the line reads:

```
pool acme-agents agent claude-code: not ready; set CLAUDE_CODE_OAUTH_TOKEN where submits run (https://code.claude.com/docs/en/authentication); or add to /home/me/.config/wherry/config.yaml: credentials: {claude-code-oauth-token: {command: [your-secret-tool, get, <name>]}}
```

Set the variable as step 1 shows and run `wherry host init` again.
A rerun keeps every setting and prints the ready lines again.

When a topic has questions, use the arrows and Enter to choose, or choose Skip to leave a setting for later.
Ctrl-C ends init with `interrupted`.
When standard input or standard error is not a terminal, init asks nothing and prints the key ID alone to stdout.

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
Run `wherry host init` again to see the ready line for the source: `from command, unchecked` for a command, which init
never runs, or `from file` for a file.
[Credential sources](security.md#credential-sources) sets out the rules for each kind of source.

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
receiver=nomad-1 pool=acme-agents capacity=1 in_flight=0 advertisement_age=4s status=live
  profile=container plugin=nomad agent=claude-code ready=true labels=isolation=container replicas=1 in_flight=0 inline_limit=45056
    credential=claude-code-oauth-token target=env:CLAUDE_CODE_OAUTH_TOKEN status=ready description="Claude Code"
```

This output is the Nomad receiver's.
The receiver name, plugin and profile follow your receiver page.
Each credential line gives the credential's name, its target and its status.
`status=ready` means this host has a value for the credential.
`status=missing` means this shell has no `CLAUDE_CODE_OAUTH_TOKEN` and the configuration names no source.

## Check that it worked

- `wherry host init` prints `pool acme-agents agent claude-code: ready`.
- `wherry host receivers` shows your receiver as `live` and its profile as `ready=true`.

Next, [run a first task](install-first-task.md).
