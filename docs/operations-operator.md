# Operator operations

## Prepare Kafka

wherry is tested against Kafka 4.3. `wherry operator` creates its topics, ACLs,
principals and group configurations; the cluster itself is prepared once.

- **Share groups** are enabled, so receivers can claim tasks. See
  [KIP-932](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka).
- **A TLS listener with SCRAM-SHA-512** is reachable from every host and
  receiver. Every principal wherry issues uses SCRAM-SHA-512, so a listener
  that enables only SCRAM-SHA-256 cannot serve wherry; the super user
  `wherry operator init` uses may log in with SCRAM-SHA-256
  (`--super-user-mechanism`). Its address goes into every bundle. The
  operator, each host and each receiver trust its certificate through their
  machine's trust store plus the `ca_cert` of their configuration
  ([Broker and S3 trust](security.md#broker-and-s3-trust)).
- **An authoriser** denies anything no ACL allows, and `super.users` names
  the Kafka super user, which `wherry operator init` uses once. See
  [Authorization and ACLs](https://kafka.apache.org/documentation/#security_authz).
- **`auto.create.topics.enable=false`**, so a mistyped topic name fails.
- **`connections.max.reauth.ms`** is set broker-wide on every broker.
  Revocation and `revoke` read that key from each broker, wait at least the
  longest value, and fail while it is unbounded. A listener-prefixed override does
  not count.
- **`transaction.max.timeout.ms`** is short enough to wait out:
  revocation waits at least the longest of it,
  `connections.max.reauth.ms` and
  `group.share.max.record.lock.duration.ms`. See Kafka's
  [`transaction.max.timeout.ms`](https://kafka.apache.org/documentation/#brokerconfigs_transaction.max.timeout.ms)
  for its default.
- **One SCRAM principal** exists: the Kafka super user. `wherry operator
  init` creates `wherry.operator` and grants it its ACLs.

### Strimzi

On a [Strimzi](https://strimzi.io/documentation/) cluster, declare the
super user as a `KafkaUser` resource. `wherry operator` creates
`wherry.operator` and the host and receiver principals through the Kafka
Admin API, which Strimzi's User Operator removes unless it ignores them. Set
the User Operator's `STRIMZI_IGNORED_USERS_PATTERN` environment variable, as
[Ignoring specific users](https://strimzi.io/docs/operators/latest/deploying.html#con-ignoring-some-users-in-user-operator-str)
describes, to:

```
^wherry\.(operator|tnt\..+|rcv\..+)$
```

The pattern matches `wherry.operator`, every host principal
`wherry.tnt.<tenant>.<host>` and every receiver principal
`wherry.rcv.<receiver>`.

Strimzi issues and renews the cluster CA. Install its certificate in the
trust store of every machine that reaches the broker, or give it to each
party as `ca_cert`; on OpenShift the CA goes in the receiver's local
configuration as `ca_cert`, as [Broker and S3 trust](security.md#broker-and-s3-trust)
describes. When Strimzi replaces the CA certificate, install the new one the
same way, with a restart where `ca_cert` holds it.
[Certificate renewal](https://strimzi.io/docs/operators/latest/deploying.html#con-certificate-renewal-str)
gives Strimzi's timing.

## Set up `wherry operator`

Make one working directory per installation and run
[`wherry operator init`](commands.md#wherry-operator-init) in it with the
Kafka super user, from flags or, on a terminal, its prompts:

```sh
mkdir wherry-prod && cd wherry-prod
wherry operator init --broker kafka.example.com:9093 \
  --super-user kafka-admin --super-user-password @/etc/wherry/admin-password
```

The listener's certificate chains to a CA in this machine's trust store, or
to one given as `--ca-cert` ([Broker and S3 trust](security.md#broker-and-s3-trust)). `init` creates `wherry.operator` with a new password, grants it the
[ACLs provisioning needs](security.md#the-operator-principal), creates the
`wherry.operator` and `wherry.requests` topics, and writes `operator.yaml` and
`operator.password`. The broker address is what host bundles name, so use
the address hosts reach; a receiver's file can name another. Every other
`wherry operator` command runs in the working directory, or with `--dir`,
and connects as `wherry.operator` alone. Keep the directory private: it
holds every bundle ([Security](security.md#the-operator-working-directory)).

To rotate `wherry.operator`'s password, run `init` again with the super
user. Commands then use the new password. A re-run also creates any trace
topic the install lacks and grants `wherry.operator` `Describe` on the pool
groups, which an install set up before them needs once
([Upgrade](upgrade.md#trace-topics-and-the-operator-s-group-grant)). When every operator command fails
to log in, an interrupted `init` left `operator.password` behind the
broker's: run `init` again with the Kafka super user.

### Concurrent operator commands

`approve`, `reject`, `revoke`, `remove --host` and `remove --tenant` take an
exclusive lock on `operator.lock` in the working directory before their first
read, and hold it until they exit, their waits included. The file is never
removed, and `operator init` adds it to `.gitignore`. A command that finds the
lock held waits for it with no timeout. It prints the command that holds the
lock once on standard error. It prints this as text whatever `--format` says.
For a `revoke` or `remove` holder it adds the commands that let you go first:
interrupt the holder, then run it again after your command:

```text
Warning: operator.lock held by "wherry operator revoke --tenant ben --host work" (pid 12 on mbp)
  next: kill -INT 12 (on the mbp)
  next: wherry operator revoke --tenant ben --host work
```

For any other holder it prints the line alone:

```text
Warning: operator.lock held by "wherry operator approve" (pid 12 on mbp)
```

Interrupt only a `revoke` or a `remove`, which you run again
afterwards, and never an `approve`, which you leave to finish: an
interrupted `approve` can leave its upsert on its way to the broker
([An upsert the broker makes later](security.md#an-upsert-the-broker-makes-later)).
A removal's wait can hold the lock for as long as the broker's
`transaction.max.timeout.ms`, 15 minutes by default. `add --host`, `rotate`,
`list requests`, `check` and `remove --receiver` take no lock. The lock
reaches one directory on one machine
([The operator lock](security.md#the-operator-lock)).

Run the other operator commands one at a time: they do not wait for each
other, and running them concurrently is not supported.

Each operator command that changes Kafka ends
by converging Kafka on the records of `wherry.operator` as read to its end,
not on the ones it read when it started
([Operator convergence](design.md#operator-convergence)). When
`wherry.operator` keeps growing, the command fails after five passes with
`wherry.operator moved during each of 5 convergence passes`; run it again.

A command that returns without an error leaves Kafka matching every record
on `wherry.operator` when its last pass ended. A command still running can
change Kafka after that, but its own passes then follow. A command that
fails before it writes a record writes nothing to `wherry.operator`. Topics,
a new host's or receiver's credential, or a new receiver's grants it made
first stay, the grants until the next command's pass. A receiver reissue
that a revocation overtakes refuses with `cannot return
after its membership end` and writes no bundle. A command's pass deletes the
grants a concurrent command adding a receiver makes before its record. That
command's own pass restores them, and a peer denied meanwhile exits and is
restarted by its supervisor.

A recorded profile's signature topic exists before its record. A topic
missing afterwards was deleted outside wherry: `operator check` names it, and
applying the pool's file with the same terms recreates it before its
no-update path. A receiver never creates a topic: its poll of a missing one logs an error
and retries every 2 seconds.

## Create a pool

Prerequisites: the working directory
([Set up `wherry operator`](#set-up-wherry-operator)).

A pool's terms apply to every receiver in it. Write them as a
[terms file](configuration-operator.md#pool-terms) at `pools/acme-agents.yaml` in the
working directory and create the pool:

```sh
wherry operator apply --pool pools/acme-agents.yaml
```

For a missing `.yaml` path on a terminal, `apply --pool` asks first for the
name, then for the agents, their models and credentials, the default agent,
the quotas and the start-by limit, writes that path, then applies it. Any
other missing path is refused.

The [pool terms example](configuration-operator.md#pool-terms-example) sets every field except a credential's `file`,
as one file and as a directory. Each profile signature, an agent and all its
labels, gets its own task topic; a label change moves a profile to a new one,
as [Signatures](configuration-operator.md#pool-terms) describes.

- `delivery_limit` bounds how often the broker delivers one task. A task
  reaches only members with a ready profile of its signature, so the limit
  counts attempts. Hops between members do not set the limit. A member that fails to start a task retries it in
  place for 5 minutes, as [In-place retries](a2a-extension-v1.md#in-place-retries)
  describes, then returns it to the pool, which uses a delivery. The member
  that failed may be handed the task again even when a peer with the same
  signature could start it. A profile that goes
  unready between a claim's subscription and its fetch has its task released.
  Only one replica per profile polls at a time, and it closes before another
  replica polls after the readiness withdrawal. A `replicas` value of 0 or an
  absent field means one replica.
  From
  attempt `delivery_limit` minus 1, a receiver ends a run it would return to the
  pool `TASK_STATE_FAILED` with `delivery budget exhausted`, except in the
  cases the [extension](a2a-extension-v1.md#delivery-budget) lists. `pool
  apply` refuses a `delivery_limit` above the broker's
  `group.share.max.delivery.count.limit`.
- `lock_duration` is how long a claim survives without renewal. Receivers
  renew every 10 seconds. `apply --pool` refuses a `lock_duration` above the
  broker's `group.share.max.record.lock.duration.ms`.
- `start_by_limit` is the latest `task_started_by` a task may ask for, from
  its submission, and bounds how long after its submission a run's task is
  admitted. It defaults to 72 hours. For a pool with `storage`, it plus six
  hours must not exceed 7 days, the longest an S3 SigV4 presigned URL lasts.
  See [Retention](#retention).
- `reply_limit` bounds the redacted reply a result returns beyond the 64 KiB
  its text carries; it defaults to 1 MiB, or to `output_limit` when that is
  lower, and `apply --pool` refuses one over `output_limit`,
  which also bounds the outcome file. A longer reply is cut to it, and the
  result says so.
- `output_limit` bounds a run's outputs; it defaults to 8 MiB. The
  broker's record limit bounds a task's inline input files, and
  `apply --pool` records it in the terms. See
  [Size a pool against the broker](#size-a-pool-against-the-broker).
- An agent's `credentials` lists the credentials it takes, each
  `{name, env}` or `{name, file}`: the environment variable, or the file in
  the directory `WHERRY_CREDENTIALS_DIR` names, the agent finds it at.
  `required: false` makes it optional: a run gets it when its host resolves
  it, from a configured source or, for a target the
  [catalog reads](credential-variables.md), from the submitting process's
  variable, and goes without it otherwise. A credential every run needs
  stays required, the default. `apply --pool` refuses a duplicate name, two credentials on
  one target, both or neither of `env` and `file`, and an `env` a plugin
  sets itself, such as `HOME` or `WHERRY_CREDENTIALS_DIR`:

  ```yaml
  agents:
    - name: codex
      credentials:
        - {name: openai-api-key, env: CODEX_API_KEY}
        - {name: github-token, env: GH_TOKEN, required: false}
  ```

- `vcs` lists the hosts a task's agent may clone from; without it the
  pool takes no git input. See [Git repositories](operations-hosts.md#git-repositories).
- An agent's `models` lists the models a task may name for it, and its
  optional `default_model`, one of them, the one a task naming none runs.
  An agent with one model defaults to it; with two or more `models` and no
  `default_model`, every task for the agent names a model. wherry does not
  interpret the names. The agent's profiles read the task's model from
  `WHERRY_MODEL`, as the [agent contract](configuration-receiver.md#agent-contract)
  describes. Without `models` a task names no model and the profile's
  command sets it.

### Change a pool's terms

Prerequisites: the working directory and the pool's new terms in
`pools/<pool>.yaml`.

1. Find the receivers the new terms would strand: a receiver in the pool
   whose membership has not ended, live or not, with a plugin profile whose
   agent the new terms drop.
   `wherry operator show --receiver <receiver>` prints each profile's `agent`.

2. Reconfigure each of those receivers without the profile, as in
   [Change a receiver's configuration](#change-a-receiver-s-configuration),
   or revoke it, as in [Revoke a host or receiver](#revoke-a-host-or-receiver).

3. When the change adds or removes an agent's `models`, drain the agent's
   runs first: the change rejects its queued and redelivered runs at their
   next claim.

4. When the change alters an agent's `credentials`, including a
   credential's target, stop submitting the agent's work, and let its
   queued and running work finish. Cancel work that must not run, and
   resubmit it after the change. A task is sealed under the terms its host
   read. A receiver that opens it under other terms can fail it. Suspending
   the pool does not drain queued work.

5. When the change alters an agent's `credentials`, suspend the pool:

   ```sh
   wherry operator suspend --pool acme-agents
   ```

   The command waits only for the key custodian. For
   each running receiver in the pool, read a fresh metrics sample showing
   `wherry_claim_gated{reason="suspended"}` as `1`. A missing sample does
   not show that a receiver is stopped or suspended. Restart or stop a
   running receiver you cannot sample. A receiver reads `wherry.operator`
   when it starts, before it claims. Once a receiver has read the
   suspension, its claim gate stays closed until it reads the resume, and
   that read also carries the new terms. A claim it admitted just before
   reading the suspension can continue, which is why step 4 drains the
   agent's work first.

6. Record the terms:

   ```sh
   wherry operator apply --pool pools/acme-agents.yaml
   ```

   `apply --pool` checks every receiver in the pool whose membership has not
   ended against the new terms first, and refuses terms that would strand one, naming each
   receiver, plugin and profile:

   ```
   Error: pool terms would strand live receivers: receiver nomad-1 plugin nomad profile host: receiver agent is outside pool terms
   ```

   `--dry-run` makes the same checks and writes nothing. Receivers read
   new terms every 15 seconds, without a restart; a slow or failed read
   delays the update. A lowered `delivery_limit` applies to a task in
   flight at its next release.

7. If you suspended the pool in step 5, resume it:

   ```sh
   wherry operator resume --pool acme-agents
   ```

   Then start submitting the agent's work again.

### Retention

Receivers reject a task still unclaimed `start_by_limit` after its
submission, and a task whose `task_started_by` is later, with
`task_started_by is past the pool's start_by_limit`; `wherry submit`
refuses such a `task_started_by` before it publishes. Every run ends
within six hours after `start_by_limit`. A longer limit keeps prompts on
the broker longer. Lowering `start_by_limit` leaves the pool topics'
retention where it is, so runs submitted under the longer limit keep their
records; `apply --pool` raises the retention, and waits until the brokers
apply it, before it records a longer limit.

`apply --pool` sets the retention of the pool's task and events topics, new and
existing, to at least `start_by_limit` plus the six-hour maximum run time plus a
one-day margin, their timestamp type to `LogAppendTime`, since a run's age
runs from the broker's time, their `retention.bytes` to `-1` and
`cleanup.policy` to `delete`, so only time deletes a record, and their `segment.ms` to one hour, so
retention deletes a record within about an hour of its bound. The deadlines
of replaced pool keys fall inside this retention
([Rotation](concepts.md#rotation)). The pool's snapshot topic is compacted
and keeps its latest snapshot forever; it holds public keys only. It sets the greatest task topic's retention on the progress
topics of the pool's live receivers. With the 72-hour default that is `367200000` ms, 4 days
and six hours, after which a run's prompts leave the broker. Tenant feeds keep
statuses and results, and tenant transcript topics transcripts, outputs and
replies over 64 KiB, for 30 days, and both must keep them for at least `start_by_limit` plus six
hours, so `apply --pool` refuses a limit above 29 days and 18 hours, and
`allow` refuses a feed or transcript topic that keeps less. Identity and
configuration topics stay forever. `wherry operator check` reports a topic whose
retention drops below its bound, a pool topic whose timestamp type is not
`LogAppendTime`, and a task or events topic without the hourly
`segment.ms`, `cleanup.policy=delete` or `retention.bytes=-1`, or with more
than one partition. `apply --pool` refuses a task or events topic with more
than one partition; partitions cannot be removed, so recreate the pool's topics.

A tenant transcript topic whose retention is shorter than its feed's loses an
old run's reply and transcript before its result: the result then keeps the
reply's first 64 KiB, and `wherry result` reports the rest
`rejected by this host: gap`. `wherry operator check` does not report the
difference.

### Size a pool against the broker

Every task and every output or transcript chunk is one Kafka record, so
the broker's record limit bounds what a pool can carry. The Kafka cluster
must allow a topic `max.message.bytes` of 2 MiB (2097152): every tenant
feed and transcript topic has it, and receivers batch up to it. A result
names each output the run returned, so the largest result is a
1259793-byte record batch, over a broker's default limit. `add --tenant` creates a tenant's feed and transcript topic at 2 MiB, and
`apply --pool` sets existing ones to it. A
cluster policy that refuses the setting fails the command, and
`wherry operator check` reports a tenant topic below 2 MiB.

`apply --pool` reads
`message.max.bytes` from every broker and `max.message.bytes` from the
pool's task topics and its tenants' feeds and transcript topics, records the
task topics' lowest record limit in the pool's terms, the brokers' and the
host's batch limit when it has none yet, signs the largest output and
transcript chunks and results, and refuses the terms when one is over the
limit of those tenant topics. A topic's own `max.message.bytes` overrides
the brokers' `message.max.bytes`. `wherry operator check` measures the tenant
topics as they stand, so a feed lowered to a broker's default since reads:

```
a result record is 1259793 bytes, over the 1048588-byte record limit
```

`wherry submit` measures each signed submission against the recorded
record limit. Input files grow by about 16/9 on the wire, since they are
base64-encoded inside a record that is itself base64url-encoded. A host
batches at most 1000012 bytes, franz-go's default batch maximum, which is
below the brokers' default `message.max.bytes` of 1048588, so the host's
batch is the task topics' limit with brokers and the topics at their
defaults. Raising `message.max.bytes` or a task
topic's `max.message.bytes` leaves the limit there, and lowering either
lowers it. Run `apply --pool` after changing either, so the terms record the
new limit. An output chunk holds
256 KiB whatever `output_limit` is, so `output_limit` spans as many records
as it needs and the record limit does not bound it. A reply chunk is an
output chunk, so the same holds for `reply_limit`.

`allow` makes the same check with the new tenant's feed and
transcript topic counted.
Lowering a broker or topic limit later can leave a pool's terms too large;
[`wherry operator check`](#check-a-deployment) reports it. Receivers read
their pool's terms from `wherry.operator` every 15 seconds, so admission and
output collection use a changed limit within that window.

## Add tenants and hosts

Prerequisites: the working directory
([Set up `wherry operator`](#set-up-wherry-operator)) and the pool.
[Set up a host](install-host.md) walks through these steps for host
`laptop` of tenant `acme`, with its complete configuration.

1. Create the tenant and entitle it to a pool:

   ```sh
   wherry operator add --tenant acme
   wherry operator allow --tenant acme --pool acme-agents
   ```

2. When a pool has [S3 storage](operations-hosts.md#s3-storage), record the
   S3 key pair the store's administrator issued for the tenant, from the
   masked prompts or piped in:

   ```sh
   wherry operator storage --tenant acme
   ```

   Set a quota and a lifecycle rule on each pool's bucket. A run's receiver
   holds a policy that lets it create any number of objects of up to 5 GiB
   under the run's output prefix until the run's `task_ended_by` plus ten
   minutes ([Security](security.md#credential-envelopes)); the host deletes
   the prefix when it collects the run, and the bucket's quota bounds what
   a receiver can create before then, while the lifecycle rule removes
   what no host collects. On Ceph RGW, `radosgw-admin quota set
   --quota-scope=bucket --bucket=wherry --max-size=...` then `radosgw-admin
   quota enable --quota-scope=bucket --bucket=wherry`; an S3 lifecycle rule
   expiring `wherry/` after a few days serves every store.

3. Add each host the tenant submits from:

   ```sh
   wherry operator add --tenant acme --host laptop
   ```

   It prints the bundle's path and the command that installs it.

4. Hand the bundle, `bundles/hosts/acme/laptop.bundle`, to the host's user over
   a channel you trust. It holds the host's Kafka password and the tenant's
   S3 key pair when one is recorded, so the host needs nothing else to reach
   the broker and its pools' storage once its machine trusts the broker's
   CA.

The host's user then runs `wherry host init <bundle>`, which places the
bundle, registers the host key and writes the
[client configuration](configuration-host.md#client-configuration) with a source
for each credential the tenant's pools take, as in
[Set up a host](install-host.md#_2-initialise-the-host). It also files a
credential request for a password of the host's own: approve it, as in
[Approve a host's credential request](#approve-a-host-s-credential-request).
Until you do, the host logs in with the bundle's password.

A tenant can be entitled to several pools; run `allow` once per pool.

To rotate a host's Kafka password, approve a request the host files
([Approve a host's credential request](#approve-a-host-s-credential-request)).
To replace a lost bundle, change the broker address a host uses, or end a
password that may be known, revoke the host's password
([Revoke a host's password](#revoke-a-host-s-password)).
`apply --receiver <file> --force` gives the receiver named in `<file>` a new password and bundle.

## Add a receiver

A receiver runs a pool's tasks on the plugin profiles of its
[receiver configuration](configuration-receiver.md#receiver-configuration);
[Placement](concepts.md#placement) says how a task reaches one.
Give each host-local receiver, such as a systemd one, a `host` label of its own, as
[systemd](plugins.md#systemd) explains.
[Receiver on Nomad](install-receiver-nomad.md#run-the-receiver-in-nomad) adds receiver `nomad-1` and starts it
on Nomad.

Prerequisites: the working directory
([Set up `wherry operator`](#set-up-wherry-operator)), the pool, and a receiver
host that meets [Run a receiver](operations-receivers.md#run-a-receiver).

1. Write the configuration directory. This configuration of receiver
   `nomad-1`, against the
   [pool terms example](configuration-operator.md#pool-terms-example), runs `claude-code`
   in a container and `codex` under the `exec` driver. Its `plugin_sha256`
   pins the Nomad plugin binary's SHA-256, its line in the release's
   verified `checksums.txt` ([Install plugins](operations-receivers.md#install-plugins)); a
   `broker:` line would give the receiver a broker address other than
   `operator.yaml`'s. Write it as `receivers/nomad-1/` in the working
   directory:

   ```
   receivers/nomad-1/
     receiver.yaml
     plugins/
       nomad/
         plugin.yaml
         profiles/
           10-container.yaml
           20-host.yaml
   ```

   `receiver.yaml`:

   ```yaml
   name: nomad-1
   pool: acme-agents
   plugin_sha256:
     nomad: 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
   ```

   `plugins/nomad/plugin.yaml`, the `config` every profile inherits, with the
   name of the [platform credential](configuration-receiver.md#platform-credentials)
   that authenticates to the cluster:

   ```yaml
   # Every plugin profile of this plugin inherits these keys and can override them.
   config:
     address: https://nomad.example.com:4646
     ca_file: /etc/wherry/nomad-ca.pem
     namespace: agents
     credential: nomad-token
   ```

   `plugins/nomad/profiles/10-container.yaml`:

   ```yaml
   name: container
   agent: claude-code
   labels:
     isolation: container
   config:
     runtime:
       driver: docker
       config:
         image: registry.example.com/claude-agent:1.0
   ```

   `plugins/nomad/profiles/20-host.yaml`, on a node pool whose nodes have
   Codex installed:

   ```yaml
   name: host
   agent: codex
   labels:
     isolation: host
   config:
     node_pool: codex
     runtime:
       driver: exec
       config:
         command: /bin/sh
         args:
           - -c
           - >-
             exec codex exec --json --ephemeral --skip-git-repo-check
             --sandbox workspace-write - < "$NOMAD_TASK_DIR/prompt.txt"
   ```

   [Receiver configuration directory](configuration-receiver.md#receiver-configuration-directory)
   gives the layout and recorded order, and
   [Plugin profile merge](configuration-receiver.md#plugin-profile-merge) how a
   profile inherits its plugin's `config` and `labels`. The
   [Nomad plugin's settings](https://github.com/benemon/wherry-plugins/tree/main/nomad#settings)
   cover the `config` section, and its
   [agent jobs](https://github.com/benemon/wherry-plugins/tree/main/nomad#agent-jobs)
   how a command reads `WHERRY_MODEL`.
   [Codex's non-interactive mode](https://developers.openai.com/codex/noninteractive)
   covers the `codex exec` flags and the API key variable the pool's terms
   target.

2. Check the configuration. `--dry-run` validates the configuration
   against the pool's terms and prints the pins and each plugin profile as
   the record would hold them, writing nothing:

   ```sh
   wherry operator apply --receiver receivers/nomad-1 --dry-run
   ```

3. Add the receiver:

   ```sh
   wherry operator apply --receiver receivers/nomad-1
   ```

4. Deliver the bundle, `bundles/receivers/nomad-1.bundle`, to the receiver
   host over a channel you trust, such as the platform's secret mechanism.
   It holds the receiver's Kafka password. The receiver trusts its broker's
   certificate through its machine's trust store.

5. Install wherry and the receiver's plugins, as in
   [Install plugins](operations-receivers.md#install-plugins), and write the receiver's [local
   configuration](configuration-receiver.md#receiver-local-configuration) with a
   [source](security.md#credential-sources) for each platform credential its
   plugin profiles name. This local configuration gives `nomad-token` a
   file source:

   ```yaml
   bundle: /etc/wherry/receiver.bundle
   state_dir: /var/lib/wherry/state
   plugin_dir: /usr/local/libexec/wherry/plugins
   # The CA that signed the broker's and the bucket's certificates, when the machine's trust store lacks it. This value
   # is an example: a certificate that expired in 2021 and verifies nothing. Put the PEM of your CA here.
   ca_cert: |
     -----BEGIN CERTIFICATE-----
     MIIBbjCCAROgAwIBAgIBATAKBggqhkjOPQQDAjAeMRwwGgYDVQQDExNFeGFtcGxl
     IENBLCBleHBpcmVkMB4XDTIwMDEwMTAwMDAwMFoXDTIxMDEwMTAwMDAwMFowHjEc
     MBoGA1UEAxMTRXhhbXBsZSBDQSwgZXhwaXJlZDBZMBMGByqGSM49AgEGCCqGSM49
     AwEHA0IABKDgH46Z0Jb9ijDRVLk48an3uitOHZeFCHLHl//CE3czOjBUK8aYhf8i
     KDOaGR3cXQMiPQtlhg4wWYT4iLg313ijQjBAMA4GA1UdDwEB/wQEAwICBDAPBgNV
     HRMBAf8EBTADAQH/MB0GA1UdDgQWBBSnYcbbuJwFY2RscVcSxkcCI8YfxTAKBggq
     hkjOPQQDAgNJADBGAiEAtMamhnY5+6DmGNUyq5lrYAwO9q3hy4UBzj6rpOxyY4QC
     IQDwU2k2agkVRkUA3eGCeDwXqbGOQ+zWrjYwV85RVNKMHQ==
     -----END CERTIFICATE-----
   metrics_addr: ":9464"
   drain_timeout: 20s
   credentials:
     nomad-token:
       file: /etc/wherry/nomad-token
   # Write the receiver's spans to the trace topics; off without it.
   tracing: true
   ```

6. Start the receiver under a supervisor that restarts it when it exits and
   allows it 30 seconds to stop, with `drain_timeout: 20s`, as in
   [Run a receiver](operations-receivers.md#run-a-receiver). A
   platform credential with no source fails that plugin profile's
   configuration, and the receiver exits with:

   ```
   profile container: credential "nomad-token" has no source in the receiver's configuration
   ```

7. Check that `wherry operator show --receiver nomad-1` reports
   `status: live`, which it does once the receiver's first advertisement is
   verified against its key topic. On a host of an entitled tenant,
   `wherry host receivers` shows the same status, and `--format json` gives each profile `ready: true`.

To rotate a platform credential, replace the value at its source and
restart the receiver; the bundle stays as it is.

### Change a receiver's configuration

Prerequisites: the working directory and the receiver's new
configuration, with a `plugin_sha256` pin for each plugin type, as
[Install plugins](operations-receivers.md#install-plugins) takes it from the release's
`checksums.txt`.

1. Check the configuration. `--dry-run` validates the configuration
   against the pool's terms as `apply` does, and prints the pins and each
   plugin profile as the record would hold them, writing nothing:

   ```sh
   wherry operator apply --receiver receivers/nomad-1 --dry-run
   ```

2. Compare the output with what the receiver runs now, which
   `wherry operator show --receiver nomad-1` prints in the same format.

3. Record the configuration:

   ```sh
   wherry operator apply --receiver receivers/nomad-1
   ```

4. At its next configuration check, within 15 seconds, the receiver stops
   claiming and closes its idle claims. Each run it holds goes on to its end
   and commits its result, with no time limit. The receiver then exits and
   its supervisor restarts it with the new configuration. Check that
   `wherry host receivers` shows it `live` with the new profiles.

The password stays as it is. When the configuration's `broker` differs from
the address in `bundles/receivers/nomad-1.bundle`, `apply --receiver` rewrites
the bundle with the new address and the same password; deliver it to the
receiver host before the old address stops working. Without the bundle in
`bundles/receivers/`, `apply --receiver` records nothing and fails;
`apply --receiver receivers/nomad-1 --force` writes a new bundle with a new password. Planned changes go
through `apply --receiver`, which drains with no window.

To apply a change at once, restart the receiver through its platform, as
with `kubectl rollout restart`, `nomad alloc restart` or
`systemctl restart`. It stops within its
[`drain_timeout`](configuration-receiver.md#drain-timeout-and-the-stop-window) plus
5 seconds, and
its held runs are released to other receivers, whose next delivery of each
task adopts its job. When the new configuration renames a run's profile or
changes its agent, the adopting receiver stops and purges the run's job and
dispatches the run again.

## Approve a host's credential request

A host changes its Kafka password by request: it generates the password,
keeps it, and sends a signed request holding its salted form to
`wherry.requests`, which you approve. `wherry host init` files one when it
installs a new bundle, and `wherry host rotate --scram` files one when the
host's user runs it.

Prerequisites: the operator's working directory.

1. List the requests:

   ```sh
   wherry operator list requests
   ```

   Each line names the request ID, its tenant and host, and its state
   ([`list requests`](commands.md#wherry-operator-list)).

2. Approve a request, or every pending one, or reject one:

   ```sh
   wherry operator approve <id>
   wherry operator approve --all
   wherry operator reject <id>
   ```

   `approve` prints `request=<id> tenant=<tenant> host=<host> approved` for
   each request it approves.

3. The host uses the new password from its next command, which prints
   `request=<id> approved` on standard error. Nothing needs to be handed over.
   A running `wherry host mcp` keeps its old password and is restarted by
   the host's user after the approval.

Run `approve` or `reject` often enough that undecided requests do not pile
up: a request stays in `wherry.requests` until a pass decides it, and a
request no pass decided within 7 days is recorded `expired` by the next
`approve`.
After `wherry host rotate --key` the host's pending request is not pending
until the host's user sends it again under the new key with
`wherry host rotate --scram`.

When a pass does not finish an approval, it exits non-zero after the other
requests. What to do depends on what it printed:

| Output | Meaning | Next step |
| --- | --- | --- |
| `Error: request=<id> still approving error="<broker error>"`, with `next:` approve again and `alt:` revoke the host | The credential update timed out, lost its connection or was interrupted. The broker may still apply it, at any time ([An upsert the broker makes later](security.md#an-upsert-the-broker-makes-later)). | Run `approve` again before anything else for that host: the next pass sets the same password and records the decision. If the host is in doubt, revoke its password. |
| an error alone | The update was refused, or applied without its decision being recorded. The approval stays open. | Fix the cause and run `approve` again. An approval no pass can finish is closed by [`revoke`](#revoke-a-host-s-password). |
| an error, then `next: wherry operator revoke --tenant <tenant> --host <host>` | The decision record was refused: a `revoke` or `remove --host` of the host ran from another copy of the operator directory meanwhile ([The operator lock](security.md#the-operator-lock)). | Run `revoke` for the host again, or `remove --host` again for a host being removed. |

`reject` of a request whose approval has begun fails with `approval of <id>
has begun; run approve to finish it`: run `approve`, or close the approval with
`revoke`. A host that connects with its requested password while an approval
is under way prints `request=<id> approving`; run `approve` to finish
it. Never interrupt an `approve` ([Concurrent operator commands](#concurrent-operator-commands)).
A pass that stops for any reason, the machine's included, leaves its approval
open; the next `approve` finishes it, so run that before anything else for
the host.

## Revoke a host's password

`revoke` gives a live host a new random password and a new enrolment, and
writes its bundle. Use it to replace a lost bundle, to change the broker
address in a host's bundle, to end a password that may be known, to close an
approval no pass can finish, and to enrol a host that has no credential ID.
To keep a host out for good, [remove it](#revoke-a-host-or-receiver).

Prerequisites: the broker settings in [Prepare Kafka](#prepare-kafka), with
`connections.max.reauth.ms` bounded, and the operator's working directory.

1. Revoke the host's password:

   ```sh
   wherry operator revoke --tenant acme --host laptop
   ```

   It records the reset, sets a random password, checks that every broker the
   cluster metadata lists accepts it, waits `connections.max.reauth.ms` for the
   sessions opened with the old password to end, checks again, and writes the
   bundle ([`revoke`](commands.md#wherry-operator-revoke)). On success it
   prints:

   ```text
   tenant=acme host=laptop revoked
     bundle: bundles/hosts/acme/laptop.bundle
     next: wherry host init laptop.bundle (on the host)
   ```

   and on standard error
   `Warning: a session opened with the old password can last up to <duration> more`,
   which bounds a session that opened during the wait.

2. Hand the bundle to the host's user over a channel you trust. The host is
   offline until its user runs `wherry host init laptop.bundle`, which files a
   credential request at once.

3. Approve that request, as in
   [Approve a host's credential request](#approve-a-host-s-credential-request).

When `revoke` fails, it records no enrolment and writes no bundle:

| Output | Meaning | Next step |
| --- | --- | --- |
| `the password revoke set is refused after its wait: an upsert from an earlier command was applied after it, and an old password may work; run revoke again` | An upsert an earlier `approve` or `revoke` of the host sent was applied over this one's, and the password it carries may log in. | Run `revoke` again. |
| `probe incomplete: <error>` | A broker still refused the new password after 2 minutes, or could not be reached. | Check the broker connection, then run `revoke` again. |
| `connections.max.reauth.ms is unbounded, so revoke cannot complete` | A broker sets no bound on sessions; nothing was changed. | Set `connections.max.reauth.ms` on the brokers ([Prepare Kafka](#prepare-kafka)), then run `revoke` again. |

A `revoke` that stops at any step, interrupted or on an error, leaves the host
with no credential ID and perhaps a password that no longer works: run it
again, which starts over with a new password. When the stopped run's upsert
reaches the broker after the re-run's, the re-run fails with the first line
above, or its bundle does not log in; run `revoke` once more. A host whose
commands fail with `neither the bundle password nor the requested one is
accepted; ask the operator to revoke and re-enrol this host` needs the same:
revoke its password and hand over the new bundle.

`revoke` does not change the host key. For a host key that may be
compromised, remove the host instead.

## Revoke a host or receiver

Prerequisites: the broker settings in [Prepare Kafka](#prepare-kafka), and
the operator's working directory. `remove --host` holds the
[operator lock](#concurrent-operator-commands), so an `approve`, `reject`,
`revoke` or other removal waits for it. Commands that take no lock can run
meanwhile: the revocation deletes again, after its membership end record,
any credential or ACL one of them restored. A host's removal closes, void, an
approval an `approve` left unfinished, and does not wait for one.

1. Run the revocation:

   ```sh
   wherry operator remove --tenant alice --host laptop
   wherry operator remove --receiver nomad-1
   ```

   The command prints `[<n>/6] <step>` on standard error as each
   [revocation step](concepts.md#revocation) completes, and fails with
   `Error: [<n>/6] <step>: <cause>` at the first that does not. The wait in
   step 5 is usually the longest, so before it the command prints
   `[5/6] waiting until <time>`, the UTC time the wait ends;
   `--timeout <duration>` lengthens it, must be positive, and is
   refused below the broker-derived minimum. Once the six steps are
   complete, the command deletes the principal's bundle from `bundles/`:
   its password can never log in again.

2. If it fails with `revocation incomplete`, the line of the failed step
   ends in ` error=<cause>`. Check what that step depends on (the broker
   connection, the broker settings), then run the command again. It starts
   again from step 1 and continues from the revoking record the failed run
   left. A run that reached step 2 deleted every grant of the principal; a
   stale command can restore wherry-managed grants, which the next pass
   deletes again. A run that failed before step 2 may have left the
   principal's grants, and the run again deletes them. Step 3 already retries for up to 2 minutes while a
   broker still authorises the principal. When the random password of an
   interrupted run reaches the broker after the next run's, that run's step 3
   fails; run the command once more. The bundle stays until a run
   completes; a run that finds the principal already ended deletes it.
   Until a host's removal completes, `add --host` of it fails with `host is
   being removed; run remove --host again`.

3. For a receiver, rotate at its source each credential of the runs it
   opened and, when it held its pool's key as key custodian, of every run
   whose envelope that key opens. The receiver has seen their values.

Revoking a receiver is a hard stop, during a drain too. At its first
authorisation error, or once it reads its membership ended, the receiver
exits non-zero with `denied <op>: <error>`. It leaves the runs it holds
unacknowledged and their jobs running; the broker delivers their tasks
again, and another member adopts each job. Its supervisor restarts it, and
it exits again at its first denial, until you stop it or remove it from the
platform.

A revoked name cannot be reused. Provision a returning host or receiver
under a new name.

## Respond to a compromised receiver or pool key

A suspect receiver, or a copy of a pool key, can open every retained task
under the keys it holds. The response contains the pool, moves its key
custody, and lists what was exposed so that its credentials are rotated at
their issuers.

Prerequisites: the broker settings in [Prepare Kafka](#prepare-kafka), and
the operator's working directory. A [concurrent operator command](#concurrent-operator-commands)
that read `wherry.operator` before the suspension can restore the task
topic grants it withdrew only until one of the two commands' passes
deletes them again.

1. Suspend the pool. It takes no new work: hosts stop submitting to it,
   receivers stop claiming from it, and the key custodian refuses the open
   request of a claim that is not adopting a running job.
   Running jobs complete. A suspension does not take back the credentials a
   running job holds; rotating them at their issuers, in step 5, cuts off
   running jobs' use of them. The command returns once the key custodian
   has acknowledged the suspension, printing `pool=acme-agents suspended`;
   after that no new start opens:

   ```sh
   wherry operator suspend --pool acme-agents
   ```

2. Revoke the suspect receiver, as in
   [Revoke a host or receiver](#revoke-a-host-or-receiver). Revocation is
   the hard stop for a receiver:

   ```sh
   wherry operator remove --receiver nomad-1
   ```

3. When the revoked receiver was the pool's key custodian, wait for a new
   one. Another receiver of the pool takes over and logs
   `custodian: published pool <pool> key <id> (takeover)`.

4. Rotate the pool key and list the tasks under the suspect keys: the key
   IDs the revoked receiver held, which are the names of its state
   directory's `pool-keys/<kid>.json` files without `.json`, and the key IDs
   of its
   `custodian: published pool <pool> key <id> (<reason>)` log lines:

   ```sh
   wherry operator rotate --pool acme-agents --suspect-key <kid> --suspect-key <kid>
   ```

   The command refuses a pool that is not suspended. It waits up to 5
   minutes for the key custodian's snapshot rotated for the request,
   printing a progress line every 10 seconds, and then lists each task
   retained under those keys through that snapshot by run, tenant and
   credential names. The credential names are the task's own and every
   credential any terms of the pool have given its agent, so the list can
   name a credential the task's envelope did not hold but never omits one it
   held. The output states the oldest retained task and its age, and warns
   that tasks deleted by retention are not listed. When the wait ends without the
   snapshot, the request stands: wait for the new key custodian and run the
   command again.

5. Rotate each listed credential at its issuer, as in
   [Rotate a pool's credential](security.md#rotate-a-pool-s-credential).

6. Tenants cancel the listed runs with `wherry cancel <run-id>`. A run
   cancelled while the pool is suspended ends `TASK_STATE_CANCELED` when a
   receiver claims it after the resume, without opening its envelope. A run
   to run again is resubmitted with `wherry submit` once the pool resumes,
   since a host refuses to submit to a suspended pool.

7. Resume the pool, last:

   ```sh
   wherry operator resume --pool acme-agents
   ```

A drain of the key custodian while the pool is suspended keeps its keys to
their deadlines: it does not scan the task topics, so it re-keys nothing.

## Check a deployment

```sh
wherry operator check
```

It loads `wherry.operator`, validates every receiver configuration against its
pool's current terms, checks that every pool's largest records still fit the
broker's record limit, reports a tenant feed or transcript topic whose
`max.message.bytes` is below 2 MiB, reports topic retention below the pool's required
bounds, including an events or progress topic that keeps less than its
pool's greatest task topic, reports a profile of each receiver whose
membership has not ended whose signature topic is missing, checks each pool's task and events `segment.ms`,
`cleanup.policy`, `retention.bytes` and single partition and its
snapshot topic's configuration and single partition, and confirms that every
ACL the state calls for exists. It does not
check a plugin profile's plugin or `config` section; at start the receiver
finds the type's plugin, the plugin checks each profile's section, and the
receiver exits with `profile <name>: ...` on an error. Run it after changing
a pool's terms or a broker or topic limit: receivers apply both within 15
seconds, and `check` reports a receiver configuration or a record they no
longer fit.

Once every check passes, it lists what removal left behind, since no wherry
command deletes a topic or group: the feed, transcript, trace and host key
topics of each ended tenant, the key topic of each ended host of a live
tenant, the key and progress topics of each ended receiver, and each pool's
signature task topics that no live receiver's recorded profile uses, with the
offsets each retains.
[`wherry operator check`](commands.md#wherry-operator-check) prints them as a table.
Retention empties the data topics on its own: a feed and transcript topic
within 30 days of a record, a trace topic within 7, a task and progress topic
within the pool's bounds. The key topics keep their records forever. An ended
receiver's key topic, with `HOLDS KEYS` `true`, must stay: hosts and
receivers reading the pool's retained records verify them against it. Every
other listed topic a Kafka admin may delete with the Admin API once no
retained work needs it, as
[Removal and retained data](security.md#removal-and-retained-data) lists; a
deleted topic drops from the report. Nothing in the report fails the check.
The report is read while no other operator command runs: run `check` again
with none running before you delete a topic it lists.

## Watch a deployment

```sh
wherry operator view
```

The [operator view](operator-view.md) rebuilds the last 24 hours of runs from the records and serves them, with
every node and each pool's lag, on loopback; behind a TLS-terminating proxy with `--external-url` it serves a team.

## Reset a deployment

Every reader of `wherry.operator` stops while any record on it fails to
decode, and the error lists each such record as
`offset=<n> size=<n> sha256=<hex>`. When every such record has a higher `v`
than this release knows, a later release wrote it and the error says to
[upgrade wherry](upgrade.md#upgrade-wherry). Otherwise this release cannot read
`wherry.operator`, and the deployment needs a reset: `wherry.operator` is
append-only and read from offset 0, so no record on it can be passed over.

A record that decodes but that no reader can apply stops every reader the
same way and needs the same reset. An `approve` and a `revoke` or removal of
the same host run from two copies of the operator directory at once, which
the [operator lock](security.md#the-operator-lock) does not see, can leave
one:

```
credential record at offset <n> is for an approval that was not open: two operator directories wrote to this deployment at once; reset the deployment
```

No `wherry` command reads state while this holds, so the reset works on the
platform and on Kafka directly.

1. Stop every receiver and every `wherry host mcp` and host command.
2. Stop and remove every run's platform job (the Nomad job, Kubernetes pod
   or systemd unit each [plugin](plugins.md) creates for a run). Once the
   task topics are gone no receiver can adopt these jobs or end them at
   their deadlines.
3. As the super user, delete what `wherry operator` created: every topic whose
   name starts with `wherry.`, including `wherry.operator`, as
   [Kafka resources](design.md#kafka-resources) lists them; the groups whose
   names start with `p-`; every ACL and SCRAM credential of a
   principal named `wherry.rcv.<receiver>` or `wherry.tnt.<tenant>.<host>`;
   and the client quotas set on the `wherry.tnt.` principals. Keep the super
   user, the `wherry.operator` principal and its ACLs.
4. Run [`wherry operator init`](#set-up-wherry-operator) again, which
   creates `wherry.operator`, then set the deployment
   up again from [Create a pool](#create-a-pool), applying the kept files in
   `pools/` and `receivers/`, and give each host and receiver its new
   bundle.

## Tenant onboarding and offboarding

Run one operator command at a time.

To onboard a tenant:

1. Run `wherry operator add --tenant acme`.
2. Run `wherry operator allow --tenant acme --pool acme-agents`.
3. Run `wherry operator storage --tenant acme` when a pool has storage.
4. Run `wherry operator add --tenant acme --host laptop`.
5. Deliver the bundle over a channel you trust.
6. Run `wherry host init laptop.bundle` on the host.
7. Approve the request `host init` filed: find its ID with
   `wherry operator list requests`, then run `wherry operator approve <id>`.

Collect results before removing an entitlement.
`wherry operator deny --tenant acme --pool acme-agents` withdraws the hosts' pool access.
Hosts lose access to those runs through `status`, `result` and `logs`.
They also lose the ability to cancel them.
A command whose state load overlaps removal can fail while reading receiver keys.
Run the next command with fresh state.

To offboard:

1. Remove one host with `wherry operator remove --tenant acme --host laptop`.
   This waits for the broker-derived revocation minimum.
2. To remove the whole tenant, run `wherry operator remove --tenant acme`.
   This ends all entitlements before revoking the hosts.
   Host revocations include the broker-derived wait.
   The command removes the tenant's bundle directory after successful removal.
3. Retry a failed removal command to complete its remaining work.

An ended tenant name cannot be reused.
Removal keeps retained data; `wherry operator check` lists the topics it left
and what each retains.
See [Removal and retained data](security.md#removal-and-retained-data).
