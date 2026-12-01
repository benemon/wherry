# Quickstart: development

Run a complete instance on one machine.
Use this instance to try wherry or develop integrations.

For a deployment across machines, follow [Install](install.md).

## Before you start

- Linux or macOS on `amd64` or `arm64`.
- Docker or Podman on `PATH` that answers `docker version` or
  `podman version`. On macOS, Podman runs through `podman machine`.
- An agent harness on `PATH`, `claude`, `codex` or `gemini`, logged in. You
  can use the built-in mock agent without one.
- Ports 4646, 4647, 4648 and 9093 free on 127.0.0.1. Storage also needs port
  18080.
- 1536 MB of memory for Kafka and enough memory for the agents. Storage
  reserves another 2048 MB.

## Start your instance

`wherry dev` runs a whole deployment on one machine. It starts a Nomad dev
agent and a single-broker Kafka with TLS and SCRAM. It creates pool `dev`,
tenant `dev` with host `dev`, and receiver `dev-1`. Its agents run as you
under Nomad's `raw_exec` driver. A harness uses your own login. This instance
is for development. Nomad's ACLs are off and every agent runs with your
rights.
[Dev commands](commands-dev.md#dev-commands) describes each command.

### 1. Install wherry

Install wherry on this machine, as [Install the wherry CLI](install-cli.md)
shows.

### 2. Acquire

```sh
wherry dev init
```

Without an agent harness, acquire the mock agent alone:

```sh
wherry dev init --agent mock
```

`init` downloads Nomad 2.1.1, Kafka's image, and the newest nomad plugin
release whose plugin protocol this wherry speaks. It checks their signatures
and checksums. It records them in the instance's manifest. It asks for the
default agent when it finds more than one harness. `--agent <name>` chooses it.
`--storage-enabled` adds S3 storage on 127.0.0.1:18080. The ceph-aio job's
data lives in the container and goes with `down`.

### 3. Start

```sh
wherry dev up
```

`up` downloads nothing. It starts the environment, runs the mock agent
once, and prints:

```
ready: instance default (nomad 2.1.1, kafka 1a2b3c4d5e6f, plugin nomad/v0.1.0, wherry v0.1.0)
config: /home/me/.config/wherry/config.yaml
agents: claude-code (default), codex
submit: wherry host submit --prompt "..."
claude: claude mcp add wherry-default -- wherry host mcp
```

For the `default` instance, `up` writes the host's config, bundle and key at
the standard host paths. Every host command reads them, so the commands below
take no flags. When a host file `up` did not create is already there, or
`WHERRY_CONFIG` is set, `up` writes the host inside the instance. It prints
`export WHERRY_CONFIG=<path>`
([`wherry dev up`](commands-dev.md#wherry-dev-up)). The `claude:` line
registers the MCP server with Claude Code. A session then submits through the
`wherry-default` tools. The pool's agents are named by their
[credential catalog ids](configuration-operator.md#catalog-agents):
`claude-code` and `anthropic` run Claude Code, `codex` runs Codex and
`google` runs Gemini, and the `agents:` line names them with the default.
`up` copies `CLAUDE_CODE_OAUTH_TOKEN`, `ANTHROPIC_API_KEY`, `CODEX_API_KEY`,
`GOOGLE_API_KEY`, `GOOGLE_GENERATIVE_AI_API_KEY` and `GEMINI_API_KEY` from
its environment into the host's credential files when they are set. Each
belongs to its own agent. Nomad keeps them out of the agents' environment.
They reach an agent only through its run.
`--agent-image <name>=<image>` runs agent `<name>` in a container image, such as
one [`agent.Containerfile`](https://github.com/benemon/wherry/blob/main/docs/agent.Containerfile)
builds.

### 4. Submit

```sh
wherry host submit --prompt "List the files in your input directory."
```

It prints the run and its pool:

```text
run=run-<32 hex> submitted
  pool: dev
```

Copy the run ID, the value after `run=`.
A `Warning: unsupplied credentials: <names>` line on standard error names the agent's optional credentials the host
could not resolve.
Each harness runs its own default model.

### 5. Wait and check

```sh
wherry host result <run-id>
```

`wherry host result` prints the agent's message once the run ends.
`wherry host logs <run-id>` prints its transcript.
Confirm that `wherry host result` prints the agent's response and exits successfully.
Use `wherry host status <run-id>` to inspect the terminal state.

### 6. Stop

```sh
wherry dev down
```

`down` stops everything. It deletes the environment's data and credentials.
It removes the host files `up` created at the standard paths. Once the
instance is down, `wherry dev down --reset` deletes the downloads in its
cache. The reset refuses while the instance is up.


## Next steps

Read [Key concepts](concepts.md) to understand placement and recovery.
See [Development instance configuration](configuration-development.md) for the next tasks.
