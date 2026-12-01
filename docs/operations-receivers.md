# Receiver operations

## Run a receiver

Before you start, prepare a bundle and persistent state directory.
Install the plugins named in the receiver record.
Configure a source for every platform credential its profiles need.
For Nomad, follow the plugin's [receiver policy](https://github.com/benemon/wherry-plugins/tree/main/nomad#acl-policy).

1. Put the bundle where the receiver [looks for it](configuration-receiver.md#without-a-file), or write a
   [local configuration](configuration-receiver.md#receiver-local-configuration) that names it.
   Keep the bundle readable by the receiver alone.
2. Keep the state directory across restarts and reschedules.
   It holds the receiver's signing key and any retained pool keys.
3. Configure your platform's supervisor to restart the receiver after it exits.
   A configuration change, Kafka authorisation error or plugin exit ends the process.
   Fix or remove revoked credentials to stop repeated failed starts.
4. Set the supervisor's stop window above `drain_timeout` plus five seconds.
   Use `drain_timeout: 20s` with a 30-second stop window.
5. Run `wherry receiver run` through the supervisor, with `--config-file <file>` when the receiver keeps a file.
   Without the flag, it reads `/etc/wherry/config.yaml` when that exists, and runs without a file otherwise.
6. Check the logs for `registered key: signing=<key id>` and `configured: pool=<pool> profiles=<n> replicas=<n>`.
   `waiting for configuration` means the configuration record is missing.
7. Run `wherry operator show --receiver <receiver>` and check `status: live`
   after the receiver's first advertisement. `wherry host receivers` from an
   entitled tenant's host shows the same status.

Losing the signing key prevents reuse of the receiver's identity.
Losing pool keys can fail tasks that depend on them.
See [Lost pool keys](concepts.md#lost-pool-keys).
A plugin exit leaves held runs available for adoption.
[Plugin reference](commands.md#plugins) explains process and stream recovery.

### Keep receiver identities stable

Each receiver identity adds two topics: its key topic and its progress topic.
Each host adds one key topic.
wherry never deletes these topics.
Run each receiver with a stable identity.
Keep each receiver's bundle and its state directory.
The bundle names the receiver.
The state directory preserves the receiver's signing key.
On Nomad, the host volume keeps the state directory across restarts.
On Kubernetes, the PersistentVolumeClaim keeps it.
Run one instance per receiver.
Give each receiver its own bundle and state directory.
To scale out again, restart the same stopped receivers.
Do not apply new receiver names to scale out.
Removing a receiver leaves its topics in Kafka.

### Install plugins

The receiver ships with no plugins. Each plugin has its own
[wherry-plugins releases](https://github.com/benemon/wherry-plugins/releases),
tagged `<plugin>/<version>`, such as `nomad/<version>`. Each carries
`wherry-plugin-<plugin>_<version>_<os>_<arch>.tar.gz` for `amd64` and
`arm64`, `checksums.txt` and `checksums.txt.sigstore.json`. The `os` is
`linux` for every plugin, and also `darwin` for the Nomad and Kubernetes
plugins, which a receiver on macOS runs on its host. Download the
archive and the checksums, verify the checksums' signature with
[cosign](https://docs.sigstore.dev/cosign/system_config/installation/), check
the archive against them, and extract the plugin:

```sh
plugin=nomad version=<version> os=linux arch=amd64
base=https://github.com/benemon/wherry-plugins/releases/download/$plugin/$version
archive=wherry-plugin-${plugin}_${version}_${os}_${arch}.tar.gz
curl -fsSL --remote-name-all "$base/$archive" "$base/checksums.txt" "$base/checksums.txt.sigstore.json"
cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
  --certificate-identity-regexp "^https://github\.com/benemon/wherry-plugins/\.github/workflows/release\.yml@refs/tags/$plugin/v" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
grep "  $archive\$" checksums.txt | sha256sum -c -
tar -xzf "$archive" --strip-components=1 "${archive%.tar.gz}/wherry-plugin-$plugin"
```

On macOS, `shasum -a 256 -c -` takes the place of `sha256sum -c -`.

`gh attestation verify "$archive" -R benemon/wherry-plugins` verifies the
archive's provenance attestation in place of the signature and checksum steps.

Install each plugin as `wherry-plugin-<type>` in one directory on the
receiver host. A symbolic link to the binary is accepted:

```sh
install -d /usr/local/libexec/wherry/plugins
install -m 0755 wherry-plugin-nomad /usr/local/libexec/wherry/plugins/
```

Then pin the binary's SHA-256 on the receiver's record. `checksums.txt`
holds a line for each plugin binary,
`wherry-plugin-<plugin>_<version>_<os>_<arch>`, beside the archive's; the
binary in the archive has that SHA-256. In the working directory, with the
verified `checksums.txt`, print it:

```sh
awk -v name="wherry-plugin-${plugin}_${version}_${os}_${arch}" '$2 == name {print $1}' checksums.txt
```

Set it as the type's entry in the receiver configuration's `plugin_sha256`,
which holds one for each plugin type the configuration names, and apply it,
here the configuration directory of [Add a receiver](operations-operator.md#add-a-receiver):

```sh
wherry operator apply --receiver receivers/nomad-1
```

The receiver drains and restarts as in
[Change a receiver's configuration](operations-operator.md#change-a-receiver-s-configuration), and
starts each plugin only from a binary whose SHA-256 is the pin.
[go-plugin's `SecureConfig`](https://pkg.go.dev/github.com/hashicorp/go-plugin#SecureConfig)
checks it when the receiver starts the plugin. A binary whose SHA-256 differs
fails with
`profile <name>: plugin type <type>: <path> has SHA-256 <hex> and the pin is <hex>`,
and a type with no binary with `profile <name>: no plugin for type <type>`.

An upgrade or rollback takes the same steps with the other version, in this
order:

1. Verify the new version's `checksums.txt` and record its pin with
   `wherry operator apply --receiver`.
2. Roll the receiver's binary, or its image, to the new version at once.

The receiver reads the new record, drains and exits, and from its next start
runs only a binary with the new pin. A restart between the two steps
refuses the old binary with the SHA-256 error above, and the receiver
restarts until the new binary is in place.

To check the install, start the receiver and find one line per plugin,
logged when the receiver starts it:

```text
receiver: <date> <time> plugin <type>: version <version> protocol <n>
```

A plugin that leaves `pluginsdk.Version` unset logs `version unreported`.

### Platforms

Each plugin's README runs the receiver on its platform, with its steps:

- [Nomad](https://github.com/benemon/wherry-plugins/tree/main/nomad#run-the-receiver-in-nomad),
  as a service job whose
  [workload identity](https://developer.hashicorp.com/nomad/docs/concepts/workload-identity)
  gives the Nomad plugin its token;
- [Kubernetes](https://github.com/benemon/wherry-plugins/tree/main/kubernetes#run-the-receiver-in-the-cluster),
  OpenShift included, as a Deployment;
- [systemd](https://github.com/benemon/wherry-plugins/tree/main/systemd#run-the-receiver-as-a-systemd-service),
  as a service unit.

[Plugins](plugins.md) embeds each example.

### What a receiver subscribes to

Each profile has one share client per effective replica, subscribing only to that
profile's signature topic through the pool's share group. One client per profile
polls at a time; the others stay joined, so the next takes over without a join
([Claim topology](design.md#claim-topology) explains why). A crashed receiver
therefore leaves about one parked fetch per profile, and each can use one of a
task's bounded deliveries. A loop also keeps its client across claims: after a
claim ends with an accept or reject the broker answered without error, and no
further task was fetched meanwhile, the next poll is on the same member and
does not wait for a join. Any other end of a claim closes the client, which
releases what it holds. When its profile becomes unready it closes its idle
client; when ready again it rejoins after that close completes. Other profiles'
idle clients keep their share group membership. Held clients keep renewing through readiness
changes. A label, agent or replica change through `apply --receiver` exits the
receiver after its held runs end, so its platform restarts it on the new record.

`wherry_profile_ready` names each configured profile's signature topic and
whether its latest local readiness evaluation included it in the ready
offers; `show` maps a topic to its labels. It describes the desired
subscription when claiming is permitted. It does not report live Kafka membership. It
reflects the latest completed local offer evaluation: advertisements are
scheduled every 30 seconds, but each profile's sweep and readiness check run
in turn, each bounded by the advertise interval, so an evaluation can be
later, and offers are set before the advertisement is published, so a failed
publish can leave newer local offers than the last acknowledged
advertisement. No fixed freshness bound applies. A ready profile reads 1 even
while the claim gate is closed; `wherry_claim_gated` says, by reason, whether
a restriction prevents a new poll, and its `no_ready_offer` reason is 1
exactly when every `wherry_profile_ready` of the receiver is 0. Two profiles
with the same agent and labels name the same topic, with one subscriber per replica of each profile.

When a profile goes unready between a claim's subscription and its fetch, an
already-claimed run past an unmet start or end bound continues cleanup. For
other tasks that reach the readiness check:

1. Below `delivery_limit - 1`, the receiver releases the task, logs
   `run <run>: no ready profile for topic <topic>; releasing`, and records no
   start failure. `wherry_claims_total` still counts it.
2. From `delivery_limit - 1`, the receiver commits a `delivery budget
   exhausted` terminal and rejects the task. If that commit fails, it releases
   the task.

Only one replica per profile polls at a time, and it closes before another
replica polls after the readiness withdrawal. A `replicas` value of 0 or an
absent field means one replica.

### A receiver with no ready offer

A receiver offers a profile only while the profile's plugin reports it ready.
A receiver with no ready offer opens no new claim polls. Each loop closes its
idle client when it observes the gate closed. An in-flight poll may still
return a task, which goes through the admission checks.
After an advertisement makes a profile ready, that profile's loops rejoin, unless its pool is suspended (`wherry_claim_gated{reason="suspended"}`) or it holds a [pending run](#a-receiver-with-a-pending-run) (`wherry_claim_gated{reason="pending_run"}`); closing waits for the in-flight fetch, and joining takes about one share group heartbeat (`group.share.heartbeat.interval.ms`, 5 seconds by default) before the new member can fetch.
Its held runs keep running, renewing and reading cancels.
`wherry_claim_gated{reason="no_ready_offer"}` is 1 while it has no ready offer. It reports a restriction on opening new polls. It does not report observed polling.

Each advertisement logs a line for every profile whose plugin reports it not ready:

```text
receiver: <date> <time> profile <name> readiness: not ready
```

When every member of a pool has no ready offer, you see these consequences:

- Queued tasks wait in the queue and spend no more of their delivery budget.
- A task whose `task_started_by` passes while it waits is rejected when a ready member fetches it.
- Adopting or stopping an orphaned job waits until a member is ready again.
- Ending a run that is past its bounds waits until a member is ready again.
- A queued task that its host cancelled gets its terminal status only once a member is ready again.
- None of these waits has a fixed bound.

A receiver with ready offers fetches only the tasks of their signatures.
A task on a signature no live member serves waits on its topic and spends no delivery; its host reports it at `task_started_by` with `no receiver claimed the task`.
Until then `wherry host status <run-id>` says why it waits, from the receivers' advertisements: a full profile, a receiver that is not claiming and why, or no live profile on its signature.
A receiver advertises each ready profile's `replicas` and `in_flight`, and `gated` while it claims nothing: `suspended`, `no_ready_offer`, `pending_run`, or `draining` while held runs finish after a configuration change or a stop.

### A receiver with a pending run

A run is pending while the platform holds its job and has not placed it.
Pending means not placed only: queued in Nomad, or held by a blocked evaluation with no allocation, and unschedulable or scheduling-gated in Kubernetes.
A systemd job is never pending.
The receiver writes the run's `placing` status, `waiting for placement (<reason>)` with the platform's reason, and writes it again each time the reason changes.

A receiver that observes any held run pending stops claiming:

- It opens no new poll of its pool while any held run is pending.
- It ends an open idle poll and admits a task that poll returns.
- It claims again only when no held run is pending.
- Its held runs keep running, renewing and reading cancels.

`wherry_claim_gated{reason="pending_run"}` is 1 while it holds a pending run. It reports a restriction on opening new polls. It does not report observed polling.

A receiver holds at most the sum of its profiles' effective replicas in records,
with each profile's fresh tasks bounded by its replicas. Redelivery can adopt a
job in another profile. A run waiting for placement gates every idle loop. Records
already fetched remain admissible under the admission checks.
A pending run past its `task_started_by` is stopped and fails with `not started by task_started_by (<time>)`, the time in RFC 3339.

While a member holds a pending run, a redelivery, an `ending` cleanup or a queued cancel of another task waits for that member to claim again or for another member.
None of these waits has a fixed bound.

A shutdown while a run is pending releases the claim and leaves the job for the adopter.
A plugin exit or Kafka authorisation error leaves the job and writes nothing.
A queued job left that way with no later adopter waits for the plugin's sweep.

Suspending a pool does not stop jobs already queued on the platform.
The key custodian still serves an adopting open on a suspended pool, pending jobs included.

### Metrics

Set `metrics_addr` in the receiver's [local
configuration](configuration-receiver.md#receiver-local-configuration) to serve its metrics at
`/metrics` in the Prometheus text format. The endpoint is plain HTTP with no
authentication, so bind it to an address only the scraper reaches, such as
the receiver host's address on a monitoring network, or put an
authenticating proxy in front of it:

```yaml
metrics_addr: 192.0.2.21:9464
```

Scrape it as any Prometheus target:

```yaml
scrape_configs:
  - job_name: wherry-receiver
    static_configs:
      - targets: ["192.0.2.21:9464"]
```

The `tenant` label names each entitled tenant whose runs reach the pool.
Whoever can scrape a receiver sees every tenant's activity on its pool: its
runs and their outcomes, durations, rejections and open waits. Give scrape access only to those who may
see all of the pool's tenants. No label or value carries a prompt, output,
run ID, error text, URL, image, path, node or credential name.
[Metrics reference](metrics.md) lists the families.

[`contrib/observability`](https://github.com/benemon/wherry/tree/main/contrib/observability)
holds a Grafana dashboard, `wherry-dashboard.json`, and Prometheus alert
rules, `wherry-alerts.yaml`, built from these families. Each release archive
carries them under `contrib/observability/`. The dashboard shows receivers
and capacity in use, admissions, rejections and start failures, run
durations and queue wait, open waits, platform errors and
cleanup, Kafka errors, and signature topics and the claim gate, for the pools
and receivers its `pool` and `instance` variables select. [Runbooks](runbooks.md) has a section for each
rule, which its `runbook_url` links.

Prerequisites: Prometheus scraping each receiver under the job name
`wherry-receiver`, as above, and Grafana with that Prometheus as a data
source.

1. Copy `wherry-alerts.yaml` to the Prometheus server, name it in
   `rule_files`, and reload Prometheus:

   ```yaml
   rule_files:
     - /etc/prometheus/rules/wherry-alerts.yaml
   ```

   With another job name, change `job="wherry-receiver"` in the rule
   `WherryReceiverNotAdvertising`.

2. Import `wherry-dashboard.json` in Grafana, under Dashboards, New,
   Import, and choose the Prometheus data source for its `datasource`
   variable.

3. Route the rules' `severity` label, `critical` or `warning`, in
   Alertmanager.

Each runbook states what its rule counts and the threshold it fires at.
Adjust a threshold or window in your copy of the rules to suit a pool's
volume.

#### A receiver that is not running

The shipped rules match series a receiver's scrape target returns. When
service discovery drops the target because the platform no longer runs
the receiver, Prometheus marks the target's series
[stale](https://prometheus.io/docs/prometheus/latest/querying/basics/#staleness)
and they disappear, so `WherryReceiverNotAdvertising` has nothing to
match. A target in `static_configs` stays, and its `up` of 0 fires the
rule.

The platform reports an absent receiver. `wherry-alerts.yaml` names
wherry's series alone, so add these alerts to your own rule files:

- [`absent_over_time`](https://prometheus.io/docs/prometheus/latest/querying/functions/#absent_over_time)
  returns a series when no `wherry-receiver` target is left:
  `absent_over_time(up{job="wherry-receiver"}[5m])`. It fires only once
  every target of the job is gone.
- On Kubernetes,
  [kube-state-metrics](https://github.com/kubernetes/kube-state-metrics/blob/main/docs/metrics/workload/deployment-metrics.md)
  reports `kube_deployment_status_replicas_available` for the receiver's
  Deployment.
- On Nomad, the servers'
  [telemetry](https://developer.hashicorp.com/nomad/docs/operations/metrics-reference)
  reports `nomad_nomad_job_summary_running` for the receiver's job and task
  group.
- Under systemd, node_exporter's
  [systemd collector](https://github.com/prometheus/node_exporter#disabled-by-default),
  which is off by default, reports `node_systemd_unit_state` for the
  receiver's unit.

Each tells one receiver from the others where each runs as its own
Deployment, job or unit. Link these alerts to the
[WherryReceiverNotAdvertising](runbooks.md#wherryreceivernotadvertising)
runbook.

## Stop a pool's key custodian

A key custodian that stops without re-keying its tasks leaves the tasks under its
keys to fail before they start, until their hosts resubmit them
([Lost pool keys](concepts.md#lost-pool-keys)). A planned stop hands its
custody to another receiver of the pool and re-keys those tasks. The
successor publishes a `takeover` snapshot, as for any custodian change, so
each planned stop of a custodian raises
[WherryCustodianTakeover](runbooks.md#wherrycustodiantakeover): expect it, and
check that the new custodian is the receiver the stop handed on to.

Prerequisites: `drain_timeout` over `0s` in each receiver's local
configuration and the platform's stop window set with it, as in
[Drain timeout and the stop window](configuration-receiver.md#drain-timeout-and-the-stop-window),
and another live receiver in the pool.

1. Find the key custodian: the receiver whose latest log line starting
   `custodian: published pool <pool> key` or
   `custodian: continuing as custodian of pool <pool>` is the most recent in
   the pool, and that has not logged
   `custodian: lost the custodian group's assignment for pool <pool>` since.

2. Stop the pool's receivers one at a time, as for an
   [upgrade](upgrade.md#upgrade-wherry), and wait for each to be `live` again in
   `wherry host receivers` before stopping the next.

3. When the custodian stops, check its log for
   `custodian: stepping down in pool <pool>; waiting up to <timeout> for a successor`
   and then `custodian: re-keyed <n> tasks to pool key <id> and deleted <n> pool keys`,
   and the successor's log for
   `custodian: published pool <pool> key <id> (takeover)`.

4. When the stopped custodian logged
   `custodian: no successor in pool <pool>; keeping the pool keys to their deadlines`
   or `custodian: hand over to <receiver>: <error>; keeping the pool keys to their deadlines`,
   start it again with the same state directory and keep it running. While
   it holds its keys it answers each open request for a task under them with
   a re-key wrap to the current key, and it deletes each key at its deadline,
   logging `custodian: deleted pool key <id> at its deadline`.

To remove a pool's only receiver for good, add its replacement to the pool
first, then stop the old receiver as above. A pool's only receiver waits out
`drain_timeout` for a successor that does not come and exits with its keys,
so removing it without a successor loses them. Stopping a whole pool at once,
or scaling it to zero, has its custodian wait out `drain_timeout` the same way,
within the stop window.

## Rotate a receiver key

A receiver signs with the key in its state directory for as long as it runs,
and [`wherry receiver rotate --key`](commands.md#wherry-receiver-rotate) takes
the lock the running receiver holds on `receiver.lock` in that directory, so
the order is stop, rotate, start. The rotation reads the receiver's local
configuration, so it runs where the receiver runs, with its bundle and
`state_dir` in place:

```sh
wherry receiver rotate --key --config-file /etc/wherry/config.yaml
```

It prints `key_id=<new key id> rotated` and an `old_key_id: <old key id>` line under it. It writes nothing and fails for
a running receiver, with `state directory <dir> is held by another receiver
process`; for a receiver that has never started, whose key topic is empty;
and for a state directory whose key is not the key topic's current key, as a
restored backup or another receiver's volume holds, with `receiver key topic
holds another key than the state directory`.

Each platform runs that command in the receiver's place. The steps below use
the names of the install guides' examples.

### On systemd

The unit's bundle is a credential, at a path that exists only while the unit
runs, so the rotation reads a copy of the configuration that names the
bundle's file. As root, as the unit runs, with the unit's path to `wherry`,
which sudo's default `secure_path` leaves out:

```sh
systemctl stop wherry-receiver
sed 's|^bundle:.*|bundle: /etc/wherry/receiver.bundle|' /etc/wherry/config.yaml > /run/wherry-rotate.yaml
/usr/local/bin/wherry receiver rotate --key --config-file /run/wherry-rotate.yaml
rm /run/wherry-rotate.yaml
systemctl start wherry-receiver
```

### On Kubernetes

Scale the receiver to zero, run the rotation as a Job that mounts what the
Deployment mounts, then scale it back:

```sh
kubectl scale deployment wherry-receiver --replicas=0
kubectl wait --for=delete pod -l app=wherry-receiver --timeout=60s
kubectl apply -f rotate-key.yaml
kubectl wait --for=condition=complete job/wherry-receiver-rotate-key --timeout=120s
kubectl logs job/wherry-receiver-rotate-key
kubectl delete job wherry-receiver-rotate-key
kubectl scale deployment wherry-receiver --replicas=1
```

`rotate-key.yaml`, with the Deployment's image, its ConfigMap and Secret and,
where the Deployment's pod has an `fsGroup`, the same one. The example's
kustomization adds a hash of their content to the ConfigMap's and Secret's
names, so take them from the Deployment:

```sh
kubectl get deployment wherry-receiver -o jsonpath='{range .spec.template.spec.volumes[*]}{.name}={.configMap.name}{.secret.secretName}{"\n"}{end}'
```

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: wherry-receiver-rotate-key}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      securityContext:
        runAsNonRoot: true
        seccompProfile: {type: RuntimeDefault}
        fsGroupChangePolicy: OnRootMismatch
      containers:
        - name: rotate
          image: wherry-receiver
          args: [receiver, rotate, --key, --config-file, /etc/wherry/config/config.yaml]
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}, readOnlyRootFilesystem: true}
          volumeMounts:
            - {name: config, mountPath: /etc/wherry/config, readOnly: true}
            - {name: bundle, mountPath: /etc/wherry/bundle, readOnly: true}
            - {name: state, mountPath: /var/lib/wherry}
      volumes:
        - {name: config, configMap: {name: wherry-receiver-config-HASH}}
        - {name: bundle, secret: {secretName: wherry-receiver-bundle-HASH, defaultMode: 0440}}
        - {name: state, persistentVolumeClaim: {claimName: wherry-receiver-state}}
```

`backoffLimit: 0` keeps a failed rotation from running again unread. The
receiver's Deployment keeps `strategy: Recreate` for the same lock: a rolling
update starts the new pod while the old one still holds the state directory,
and the new pod fails until the old one has exited. The lock is a `flock` on
a file in the state directory. A file system that does not carry locks
between nodes excludes only the receivers of one node, so the state claim
stays `ReadWriteOnce` as well.

### On Nomad

The receiver's bundle and configuration are items of the Nomad variable
`nomad/jobs/wherry-receiver`, which Nomad lets the job of that name read. The
rotation is another job, so with ACLs enabled it needs a policy of its own on
that variable. Stop the receiver, run the rotation as a batch job on the
receiver's volume, then run the receiver's job again:

```sh
nomad job stop wherry-receiver
nomad acl policy apply -namespace default -job wherry-receiver-rotate-key \
  wherry-receiver-rotate-key rotate-key.policy.hcl
nomad job run -var image=IMAGE rotate-key.nomad.hcl
nomad alloc logs -job wherry-receiver-rotate-key
nomad job stop -purge wherry-receiver-rotate-key
nomad job run -var image=IMAGE wherry-receiver.nomad.hcl
```

`rotate-key.policy.hcl`:

```hcl
namespace "default" {
  variables {
    path "nomad/jobs/wherry-receiver" {
      capabilities = ["read"]
    }
  }
}
```

`rotate-key.nomad.hcl`, with the receiver job's image, driver and volume:

```hcl
variable "image" {
  type = string
}

job "wherry-receiver-rotate-key" {
  type = "batch"

  group "rotate" {
    volume "state" {
      type            = "host"
      source          = "wherry-receiver"
      access_mode     = "single-node-single-writer"
      attachment_mode = "file-system"
    }

    restart {
      attempts = 0
      mode     = "fail"
    }

    reschedule {
      attempts  = 0
      unlimited = false
    }

    task "rotate" {
      driver = "docker"

      config {
        image = var.image
        args  = ["receiver", "rotate", "--key", "--config-file", "/local/config.yaml"]
      }

      template {
        destination = "secrets/receiver.bundle"
        perms       = "0600"
        uid         = 1001
        gid         = 0
        data        = <<-EOT
          {{ with nomadVar "nomad/jobs/wherry-receiver" }}{{ .bundle }}{{ end }}
        EOT
      }

      template {
        destination = "local/config.yaml"
        data        = <<-EOT
          {{ with nomadVar "nomad/jobs/wherry-receiver" }}{{ .config }}{{ end }}
        EOT
      }

      volume_mount {
        volume      = "state"
        destination = "/var/lib/wherry"
      }
    }
  }
}
```

Keep `signing.key.next` if a rotation is interrupted.
The next start reconciles it against the key topic.
Removing it after publication loses the new key.
For a suspected compromise, [revoke the receiver](operations-operator.md#revoke-a-host-or-receiver).
