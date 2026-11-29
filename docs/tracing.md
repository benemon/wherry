# Tracing

wherry can write OpenTelemetry spans for every step of a run: the host's
submit, the receiver's attempts and plugin calls, the custodian's key exchange
and the terminal records the host reads back. Each process writes its own
spans to Kafka under its own principal, as OTLP records on a trace topic per
tenant, through a small second Kafka connection kept for traces alone. There
is no collector in the write path and no OTLP endpoint; any trace viewer that
reads Kafka, or an OpenTelemetry Collector with its Kafka receiver, reads the
topics.

Tracing is off by default. When it is off, no span is built, no record
carries a header, no second connection is opened, and the tracing
calls on the run path allocate nothing and leave their context as it was.

## Turning it on

Each role turns tracing on in its own configuration; nothing else does. The
`OTEL_EXPORTER_OTLP_*` and `OTEL_TRACES_EXPORTER` variables are not read.

| Role | File | Field |
| --- | --- | --- |
| host | [`config.yaml`](configuration-host.md#client-configuration) | `tracing: true` |
| receiver | the [local configuration](configuration-receiver.md#receiver-local-configuration) | `tracing: true` |
| operator | [`operator.yaml`](configuration-operator.md#operator-working-directory) | `tracing: true` |

A host's spans go to its tenant's topic. A receiver writes the spans of each
run to the run's tenant's topic and the spans outside a run, its start and its
custodian's key rotations, to `wherry.traces`. The operator writes a span per
command: one naming a tenant goes to that tenant's topic, the others to
`wherry.traces`.

## Topics and grants

| Topic | Holds |
| --- | --- |
| `wherry.traces.<tenant>` | every span of the tenant's runs, from every role, and the operator's commands on the tenant |
| `wherry.traces` | spans of no tenant: receiver start, custodian rotation, pool and receiver commands |

Each record is one OTLP `ExportTraceServiceRequest` in protobuf, holding the
spans of one trace that one export of one process produced, keyed by the trace
ID in lowercase hex. A trace spans the roles, so a run's trace is several
records with the same key, in append order. Records of different traces are
never mixed.

The operator creates the topics and the grants. `wherry operator add --tenant`
creates `wherry.traces.<tenant>` and `wherry operator init` creates
`wherry.traces`; on an install that predates them, running `init` again
creates every live tenant's topic too
([Upgrade](upgrade.md#trace-topics-and-the-operator-s-group-grant)). Each
has one partition, `cleanup.policy=delete`,
`message.timestamp.type=LogAppendTime`, `retention.ms` of 7 days and
`max.message.bytes` of 1 MiB, the trace client's batch maximum; `operator
check` reports one that is missing or drifted. Auto-creation stays off.
Tracing turned on before the topics and grants exist logs the expected
refusals, `UNKNOWN_TOPIC_OR_PARTITION` and `TOPIC_AUTHORIZATION_FAILED`, once
an hour, and loses those spans. The grants are literal and reconciled from
the operator's records like every other
([ACLs](design.md#acls)):

| Principal | Topic | Operations |
| --- | --- | --- |
| host `wherry.tnt.<tenant>.<host>` | `wherry.traces.<tenant>`, whether or not the tenant has a live entitlement | READ, WRITE, DESCRIBE |
| receiver `wherry.rcv.<receiver>` | `wherry.traces.<t>` for each tenant `<t>` entitled to its pool now or before, and `wherry.traces` | WRITE, DESCRIBE |
| `wherry.operator` | `wherry.traces` and `wherry.traces.<tenant>` | WRITE, DESCRIBE, held through its `wherry.` prefix grant |

A host can write only its own tenant's topic, so a span claiming another
tenant is refused by the broker with `TOPIC_AUTHORIZATION_FAILED` and lands
nowhere; a host's spans all carry its tenant, so none routes to
`wherry.traces` and no host is granted there. The same holds the other way:
any host of a tenant can write that tenant's topic, so a span is evidence of
timing. The signed records on the tenant feed stay the authority for a run's
state. Every host of a tenant reads all its tenant's
retained spans, other hosts' runs included, and keeps reading them after an
entitlement ends, so it sees the spans of runs finishing then. Tenant removal
revokes the hosts' grants, and the receivers' follow the ended entitlement as
their feed grants do; the topic stays and expires by its retention
([Removal and retained data](security.md#removal-and-retained-data)).

## Delivery

Delivery is best-effort. The OpenTelemetry SDK batches spans and sends them
through separate franz-go clients. These clients use the process's broker,
credentials, trust and principal. Tracing never uses the process's task-record
client.

| Process | Trace clients |
| --- | --- |
| host command | one host client |
| operator command | one operator client |
| receiver | one receiver client and one custodian client |

Each client connects in the background and can open its own metadata and
produce connections. It creates no topic. An export groups spans by tenant
and trace. A refused topic does not fail another topic's group.

| Bound or failure | Result |
| --- | --- |
| Buffer | 256 records and 4 MiB per client; a receiver therefore has 512 records and 8 MiB across its two clients |
| Acknowledgement | one second, including the produce request and delivery timeouts; unacknowledged records report `timeout` and are dropped |
| Shutdown | two seconds to flush and close before the process closes its task-record client |
| Batch | 1 MiB, the topics' `max.message.bytes`; a record holds at most 1 MiB less 256 bytes |
| Oversize trace | split by span into records under the trace key |
| Oversize span | dropped as `oversize`; the rest of the export continues |
| Missing topic | may report `timeout` when metadata lookup reaches the bound |
| Stalled broker | the export fails after its bound; the next export starts with an empty buffer |
| Unanswered produce request | held for at most two seconds, including client overhead |

The clients produce without idempotence. They may retry within the one-second
export bound. They never resend a record after the export times out. A trace
record is written once or dropped. A tracing stall does not delay task-record
produces.

A failed export logs its topic and a fixed class: a Kafka error name,
`timeout`, `canceled`, `client closed`, `oversize` or `error`. It logs no span
content. Each topic and class logs at most once a minute. An
`UNKNOWN_TOPIC_OR_PARTITION` or `TOPIC_AUTHORIZATION_FAILED` refusal that a
topic not yet created or an ended entitlement explains logs at most once an
hour, marked expected. A failure outside an export logs
`tracing: export failed: error`.

## Trace context on the records

The only header a wherry record carries is `traceparent`, 55 bytes under an
11-byte key, on the records that start or continue a trace: the task record
the host produces, the open request and its answers between a receiver and
its custodian, the result and the terminal status a receiver writes to the
tenant feed, and a cancel. A `tracestate` header is read and dropped; a
malformed or oversized header is ignored and the consumer starts a trace of
its own. With tracing off a record carries no header at all.

## Spans

The names below are fixed; the attributes are listed in the next section.

| Role | Span | Kind | Parent |
| --- | --- | --- | --- |
| host | `submit` | INTERNAL | root of the run's trace; a resubmission is a new root linked to the original |
| host | `read host key`, `read state`, `read advertisements`, `read pool key` | CLIENT | `submit` |
| host | `resolve credential`, `seal envelope`, `upload inputs` | INTERNAL, INTERNAL, CLIENT | `submit` |
| host | `send <task topic>` | PRODUCER | `submit`; its context travels on the task record |
| host | `send wherry.pool.<pool>.events` | PRODUCER | a cancel, under the run's `submit` when this host submitted it |
| host | `process wherry.tenant.<tenant>` | CONSUMER | the receiver's send of the result or terminal status, once per record `result` accepts |
| receiver | `process <task topic> <profile>` | CONSUMER | the host's send, one per attempt |
| receiver | `admit` | INTERNAL | the attempt |
| receiver | `run` | INTERNAL | the attempt; `wherry.retry` counts in-place start retries |
| receiver | `deliver credentials`, `await start`, `find job`, `return task`, `released` | INTERNAL | `run` |
| receiver | `plugin Dispatch`, `plugin Lookup`, `plugin Follow`, `plugin Stop` | CLIENT | `run` or the span calling the plugin |
| receiver | `upload output` | CLIENT | `run` |
| receiver | `send wherry.pool.<pool>.events` | PRODUCER | `run`; the open request, its context on the record |
| receiver | `process wherry.pool.<pool>.events` | CONSUMER | the custodian's answer |
| receiver | `send wherry.tenant.<tenant>` | PRODUCER | `run`; one for the result, one for the terminal status, one for a rejection |
| receiver | `receiver start` | INTERNAL | root, no tenant |
| custodian | `process wherry.pool.<pool>.events` | CONSUMER | the receiver's open request |
| custodian | `send wherry.pool.<pool>.events` | PRODUCER | the custodian's CONSUMER; the wrap or refusal |
| custodian | `custodian rotation` | INTERNAL | root, no tenant |
| operator | `operator <command>` | INTERNAL | root, one per command; `revocation step <n>` under a removal |

A span that fails carries an error status whose description is a fixed class:
`released`, `rejected`, `failed`, `canceled`, `timeout`, `error`, `link lost`,
`too large`, `fetch`, `plugin error`, `redirected`, `status`, `invalid input`,
`no matching receiver`, `start-by limit`, `no pool key`, `sealing failed`,
`read failed`, a task state, or a receiver's rejection label. Never the
error's text.

## Attributes

Every span, event and link attribute is one of these keys. The list is
enforced by the tests of each role. They check every exported span against
the list and search the spans for sentinel values. No filter runs at export.
A span is built only from fixed keys and values the role already holds.

| Key | Value |
| --- | --- |
| `wherry.tenant` | the run's tenant, on every span of a run from every role; a host's spans carry its tenant always |
| `wherry.run`, `wherry.attempt`, `wherry.retry` | the run ID, the delivery attempt, the in-place start retry |
| `wherry.host`, `wherry.pool`, `wherry.receiver`, `wherry.profile` | names from the configuration and the task's binding; an operator command's span carries an argument only once it has passed name validation, so a refused argument reaches no span |
| `wherry.agent`, `wherry.model` | the placement |
| `wherry.credential`, `wherry.credential.source` | a credential's name and the kind of its source, `file`, `env` or `command`; never its value or path |
| `wherry.output`, `wherry.count`, `wherry.size`, `wherry.chunks` | an output's name, a count of files or credentials, bytes, transcript chunks |
| `wherry.storage.endpoint`, `wherry.storage.bucket` | the pool terms' S3 endpoint and bucket, on `upload inputs` and `upload output`; no URL is parsed or carried |
| `messaging.system.name`, `messaging.operation.type`, `messaging.operation.name`, `messaging.destination.name`, `messaging.kafka.offset`, `messaging.consumer.group.name` | the semantic conventions for Kafka |

A resource carries `service.name` (`wherry-host.<tenant>.<host>`,
`wherry-receiver.<pool>.<receiver>`, `wherry-custodian.<pool>`,
`wherry-operator`), `service.namespace` (the role) and the SDK's own
`telemetry.sdk.*` attributes. `OTEL_RESOURCE_ATTRIBUTES` and
`OTEL_SERVICE_NAME` are ignored.

## What is never exported

- Credential values, their file paths, environment variable names and
  commands; the platform credential; the pool key and the envelope; the
  redaction key.
- The prompt, the transcript, outputs, replies and any part of a task.
- Presigned URLs and their signatures, the upload policy and its fields,
  object keys, the storage keys, the store's answers.
- Error text, plugin error messages, rejection reasons quoting the task,
  bundle passwords.
- Exception events: no span records one.

The tests of each role submit sentinel values through every path and fail on
any of them in a span's name, attributes, events, links, status or resource,
and in the bytes of the trace-topic records.

## Reading the topics

The [operator view](operator-view.md#the-api) reads a run's spans from its
tenant's topic for its drill-down, as timing only: it takes no run state,
failure or S3 fact from a span, and passes span names, attribute keys and
values through an allowlist of what its model knows.

The records are standard OTLP, so a collector reads them with its Kafka
receiver, under a principal granted READ and DESCRIBE on the topics it
follows:

```yaml
receivers:
  kafka/wherry:
    brokers: [broker.example.com:9093]
    protocol_version: 3.6.0
    traces:
      topics: [wherry.traces.acme]
      encoding: otlp_proto
    tls: {}
    auth:
      sasl:
        mechanism: SCRAM-SHA-512
        username: traces-reader
        password: ${env:KAFKA_PASSWORD}
exporters:
  otlp:
    endpoint: tempo.example.com:4317
service:
  pipelines:
    traces:
      receivers: [kafka/wherry]
      exporters: [otlp]
```

The topics are not compacted; records expire by the topics' retention, 7
days.

## Cost

With tracing on, a submit builds its spans, puts one 55-byte header on the
task record and queues the spans for export; the export itself runs in the
background through the trace client, except the flush inside the command's
close. The trace client is the one cost a process pays up front: its dial,
TLS handshake, SCRAM exchange and first metadata took about 20 ms on an
in-process broker with TLS, in the background, and it holds its own
connections and SASL sessions on the broker for as long as the process runs:
one trace client for a host or operator command, two for a receiver. In
the round-trip test on that broker, the submit's median wall time was within
the run-to-run noise of tracing off, the host's close with the flush took
under 5 ms, and a run of the test plugin produced 28 spans, about 9 KB on
the tenant's topic.
