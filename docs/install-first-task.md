# Run a first task

Submit a task from your laptop and collect its result.
You work on your laptop throughout this page.

## 1. Submit a task and walk away

Submit a task:

```sh
wherry host submit --prompt "Reply with exactly: wherry is working"
```

It prints the run and its pool:

```text
run=run-<32 hex> submitted
  pool: acme-agents
```

Copy the run ID, the value after `run=`.
A script reads it with `wherry host submit --format json ... | jq -r .run`.

The run needs nothing more from your laptop.
You can close the lid.

## 2. Collect the result

Run `wherry host result` with the run ID:

```sh
wherry host result <run-id>
```

It prints the run's state, then the reply last:

```text
Key    Value
---    -----
run    run-<32 hex>
state  task_state_completed
model  <model>

wherry is working
```

`wherry host result` waits until the run ends.
It exits 0 when the run completed.
To follow the transcript while the run goes, run `wherry host logs <run-id> --follow` in another terminal.

## Check that it worked

- `wherry host submit` prints `run=run-<32 hex> submitted`.
- `wherry host result` prints `wherry is working` and exits 0.

If `wherry host submit` refuses with `auth required`, the shell that ran it has no `CLAUDE_CODE_OAUTH_TOKEN`.
The configuration names no source for the credential either.
Set the variable as [Set up a host](install-host.md#_1-set-the-token-where-submits-run) shows, then submit again.

## Next steps

- Connect your coding agent, so it can delegate tasks itself. In Claude Code, run
  `claude plugin marketplace add benemon/wherry` and `claude plugin install wherry@wherry`.
  [Harness integration](operations-hosts.md#harness-integration) covers other harnesses.
- [Key concepts](concepts.md) explains pools, tenants, placement and recovery.
- [Receiver operations](operations-receivers.md) covers upgrades and the plugin pin.
- [Host operations](operations-hosts.md) covers git repositories, files and harnesses.
