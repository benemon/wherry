# Operator view

`wherry operator view` is a read-only map of one cluster. It shows the
brokers, pools, receivers, key custodians, hosts, tenants and storage.
It shows each run's path, state, messages and failure reason in a time window.
It also shows receiver work and share-group lag. A selected run can show its
spans and transcript. The view rebuilds this model from Kafka, then tails
the records. It serves JSON, a Server-Sent Events stream and a page on
loopback. It never produces to Kafka.

```sh
wherry operator view [--dir <dir>] [--window 24h] [--port <n>] [--external-url <url>]
```

The view connects as `wherry.operator` through the working directory's `operator.yaml`
([Working directory](configuration-operator.md#operator-working-directory)); it needs the operator's `Describe` on
the pool groups for the share-group state, which `init` grants
([The operator principal](security.md#the-operator-principal)).

## Running it locally

```sh
wherry operator view --dir /srv/wherry/operator
```

The command reads `wherry.operator`, every key topic, advertisements,
key custodian snapshots and progress topics. It then reads every pool's events
and every tenant's feed from `--window` ago. The default window is 24 hours.
It reads bounded batches until each topic reaches the listed end. Standard
error reports the rebuilt run count and duration. Standard output prints one
line:

```
http://127.0.0.1:41873/#t=0b6d...e1
```

Open that address in a browser on the same machine. The token after `#t=` is
in the fragment. Browsers do not send fragments to a server, so the token
reaches no access log. The page posts it once to `/session`. The server returns
a session cookie, and the page clears the fragment. Every API and stream
request then carries the cookie. Ctrl-C stops the view.

The view binds `127.0.0.1` only, on `--port` or a free port. No flag names another address.

## What the model holds

Every signed record is verified against its writer's key history. A retired
key verifies records appended before its retirement. It does not verify a
record appended later. The named principal must match the key owner. The
record must also match its topic.

| Record | Topic check |
| --- | --- |
| status, start failure, result | names the pool of its events topic or the tenant of its feed |
| echo | names the tenant of its feed |
| cancel | names the run's pool and tenant |

A tenant feed is open to every receiver entitled to that tenant. An echo,
status or result must therefore name its receiver's recorded pool. Each
record is verified once. A digest joins the status copy on the tenant feed to
the copy on pool events.

The model does not re-derive past membership or entitlement. Kafka ACLs and
the acting hosts and receivers decide who may write at that time. A removed
receiver's completed run remains. A still-credentialed receiver's status from
a closed interval also remains. The view shows each such signed fact with its
`signer`. The signer comes from the verified key owner in the configuration.
It never comes from record text, so a wrap the key custodian signed naming another
receiver is labelled with the key custodian. Operator, progress and trace records
are unsigned and authenticated by their topic. A held run therefore carries
the progress topic as `source` and carries no signer.

The view tails every host and receiver key topic before it folds each record
batch. A key rotation is therefore seen within a tick. A retired key stops
verifying later records. Facts already folded from such records are retracted
and counted as `retracted`.

The model keeps these run fields:

| Source | Fields kept |
| --- | --- |
| status | kind, state, event ID, attempt, receiver, append time, log offset, event, failure class and message |
| result | output names, sizes and hashes, reply size and where the run ran |

A working message is kept up to 512 bytes. A failed, canceled or rejected
reason is kept up to 1 KiB and marked `truncated` when cut. Start failures
carry a class and no message. Completed replies, artifacts, result labels and
job names are not kept. The `run_bytes` cap includes message bytes. The run
detail uses the highest attempt's terminal message as `reason`. Transcript
lines are read on request from the tenant transcript topic. Task text is read
on request from the run's task record and never kept; it is shown unredacted,
since the view has no redaction key.

No other string a record or span carries reaches a response, the stream or the
log unless it is rebuilt from the operator's configuration or a fixed set. A
tenant, pool, receiver, host, agent, model, profile or topic shows when the
configuration, the pool's terms over the window or the topic names wherry
derives from them name it, and as `unknown` otherwise. Values from fixed sets
show as `other` when outside the set. IDs and hashes must follow wherry's
grammar. An invalid event ID is derived from the record digest. A record whose
key is not a run ID is refused. An invalid output name shows as
`(invalid name)`. The page renders all text with `textContent` under its
Content-Security-Policy.

Failure classes are fixed. Start failures use `start-failure:dispatch`,
`start-failure:platform` or `start-failure:input-too-large`. Failed and
canceled terminal statuses use `key-lost`, `failed` or `canceled`. A rejection
uses `rejected`. Another terminal state uses `unclassified`.

The receiver redacts credentials of 8 bytes or more, keys, presigned URLs and
signatures from published messages and lines. Outputs are excluded from
this redaction ([Credential envelopes](security.md#credential-envelopes)). A
shorter or transformed value may remain. The view shows the same topic data
available to the tenant's hosts and the operator principal.

A receiver's runs in flight come from its progress records and its advertised count: a record of a run whose terminal
the model holds at the same or a higher attempt, or naming another tenant or task than the run's echo, is discarded;
a live receiver's advertised count is its number in flight, the progress records supply identities up to that count,
newest first, and the rest show as stale; where the count exceeds the identities the remainder is counted as
unidentified. A stale or silent receiver's runs show as `unknown`. They are not shown as ended. A released run that exhausted its
pool's delivery limit without a terminal shows as `no terminal recorded`.

A run's storage is the pool's `storage` in the terms in force when the run was admitted, from the terms
history on `wherry.operator`; a run without an echo in the window, or admitted before the first terms record read,
shows its storage as unknown. Each pool's lag is the share group's start offset against its task topics' end offsets,
labelled records not yet acknowledged past the start offset: `ok` with a count, `zero`, `unavailable` when the group
or its offsets cannot be described, and `error` with the error's class, polled every 10 seconds with the
advertisements and broker metadata.

A topic the state calls for but the cluster lacks is listed as missing and skipped. Where the earliest retained
record of a topic is newer than the window's start, the topic is marked `start expired`: retention cut the window
short.

## The transcript

`GET /api/runs/{id}/transcript` serves the lines the agent wrote to standard
output. Each line comes from a [chunk](a2a-extension-v1.md#chunk) on
`wherry.tenant.<T>.transcript`.

Name exactly one query:

| Query | Page |
| --- | --- |
| `tail=N` | the last N lines |
| `before=<seq>&limit=N` | N lines below the sequence |
| `from=<seq>&limit=N` | N lines at or above the sequence |

N is 1 to 1,000. A `before` or `from` cursor also carries `attempt`. It
carries `first` when the preceding response supplied it.

| Response field | Meaning |
| --- | --- |
| `lines` | entries with `at`, the record's append time; `attempt`; `receiver`, the signer's principal; `seq`, the line's byte offset in the agent's output; and `text` |
| `raw`, `size` | the line is not valid UTF-8 |
| `oversize`, `size` | the receiver omitted a line over 512 KiB |
| `truncated`, `size` on a line | a line over 16 KiB was cut |
| `prev`, `next` | sequences for the preceding and following pages |
| `attempt`, `first`, `reset` | the shown attempt, its lowest sequence and whether the cursor differs |
| `complete` | the last chunk was read, or a terminal run's post-terminal end was reached |
| `predates_log` | retention removed the start of the run's span |
| `missing` | the tenant has no transcript topic |
| `retry` | a `tail` scan was cut before reaching the tail; `lines` is empty |
| `read`, `seek` | records and bytes read by each phase |
| `truncated` | response bounds that were hit |
| `evicted` | other run indexes dropped to make room |

A valid UTF-8 raw part, including an empty line, uses `text`. An adopted
attempt can hide earlier lines at and above its first sequence. In that case
`reset` tells the page to reload from the tail. A complete older page returns
the requested `before` sequence as `next`. A cut page returns a lower one.

The page follows the same attempt rule as `wherry host logs`. A request scans
the transcript topic on demand and resumes a partial scan on the next request.
On a busy tenant, a page can arrive in parts with `next` at the cut. An open
run asks for later lines on model changes and at most every two seconds.

| Transcript bound | Limit |
| --- | --- |
| `transcript_bytes` | 32 MiB per request across the scan and seek |
| `transcript_records` | 20,000 records per request |
| `transcript_scan` | 15 seconds per request |
| `transcript_scans` | two concurrent requests; a third gets 503 |
| `transcript_lines` | 500,000 indexed lines per run and 2,000,000 in total |
| `transcript_runs` | indexes for 32 runs |
| `response_bytes` | less than 8 MiB per response |

The response names a bound in `truncated` when it cuts the page. A cut scan
can continue with the next request. A `tail` request returns `retry` until its
scan reaches the tail. [Operator view indexes and bounds](design.md#operator-view-indexes-and-bounds)
describes the index and eviction rules.

## Bounds

The model reports every cap it hits in `bounds`.

| Area | Bound names |
| --- | --- |
| source records and topics | `record_bytes`, `digests`, `pending`, `cursors` |
| retained runs | `runs`, `run_events`, `run_attempts`, `run_echoes`, `run_cancels`, `run_opens`, `run_bytes` |
| totals | `events`, `attempts`, `echoes`, `cancels`, `opens`, `bytes`, `progress` |
| responses and sessions | `response_bytes`, `event_bytes`, `sessions` |
| transcript | the names in [The transcript](#the-transcript) |

A run lists its own cuts in `truncated`. A response stops before its byte
bound. [Operator view indexes and bounds](design.md#operator-view-indexes-and-bounds)
records the numeric limits and eviction order.

## Freshness

The view reads every followed topic once a tick, about every 1.5 seconds, each from the last stable offset its
previous read listed, so a transaction committed between two reads is read whole and a record of an aborted one is
never read. In the normal path a stage change reaches the stream within 5 seconds. An open or orphaned transaction
pins a topic's last stable offset, so the records after it wait until it commits, aborts or times out at the
broker's transaction timeout, 15 minutes by default; a stage change can then take that long to show. A dropped
connection resumes from the same offsets on the next tick.

## The API

Every endpoint is read-only, answers JSON built from named fields, and needs the session cookie except the page, its
assets under `/assets/` and `POST /session`.

| Endpoint | Returns |
| --- | --- |
| `GET /api/model` | the model: nodes of every kind, idle ones included, the runs of the window newest first, the topics followed, counters and the bounds hit |
| `GET /api/runs/{id}` | one run: its echo, attempts and events, open requests and answers, claim decisions, cancels, result references and path, each signed fact with its signer |
| `GET /api/runs/{id}/trace` | the run's spans from its tenant's trace topic as a forest per trace ID, with markers for what was cut; a second call resumes where the first stopped |
| `GET /api/runs/{id}/transcript` | a page of the run's transcript from its tenant's transcript topic, by `tail`, `before` or `from`, as [The transcript](#the-transcript) describes |
| `GET /api/runs/{id}/task` | the run's prompt from one fetch of the task record its highest claim names, its SHA-256 checked against the task hash and its host's signature against the key history: `state` (`ok`, `not_claimed`, `not_retained` or `invalid`, the last counted as `task_invalid`), `text` (the message's text parts joined with newlines, cut at 16 KiB), `size`, `truncated` and `files`, each input's `name` and `size`; never an input's bytes, metadata, the git input, credential names or outputs |
| `GET /api/stream` | Server-Sent Events: one `model` event per change of the model, with its version |
| `POST /session` | takes `token` in a form or JSON body, compared in constant time and rate-limited, and sets the session cookie |

Span facts are advisory: any host of a tenant can write that tenant's trace topic, so the drill-down adds timing
and never takes a run's state, failure or storage facts from a span ([Tracing](tracing.md#topics-and-grants)). It tests
each record for the run ID as bytes before decoding it, skips one over the trace client's record limit before
decoding, and passes span names, attribute keys and values through an allowlist of what the configuration yields: a
span name is rebuilt from validated components, a fixed name, a topic the configuration derives, the signature task
topics of the receivers' profiles included, a profile a receiver's configuration names or an operator command of the
fixed set; a destination or group attribute passes the same test, an output attribute never: the output-name
exception is a result's alone, and a span's attribute is not a result's; anything else shows as `[other]` or is
dropped and marked. A span whose IDs are not their fixed length is skipped as malformed.

Every request passes one guard before routing. The guard checks `Host`, then
`Origin` when present, then the path, then the session cookie on the routes
that need one. An empty, dot or encoded dot or slash segment gets a fixed 404.
`CONNECT` gets 405 and `OPTIONS *` gets 400. Guard and handler responses carry
the fixed headers. Go's server answers an unreadable request, malformed line,
oversized header or slow header itself with 400, 431 or 408.

Errors carry a fixed text. Request bodies, the token, the cookie and the request path are never logged; the log
holds one line per request, the method as one of the fixed set (`GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`,
`OPTIONS` or `other`), a fixed identifier of the route matched (`page`, `asset`, `session`, `model`, `run`, `trace`,
`transcript`, `task`, `stream` or `other`) and the status, written when the response is complete, so a stream is logged when it ends. A
failed tick logs its error class alone, a Kafka error's name, `timeout`, `canceled` or `error`.

## Behind a reverse proxy

To use the view from another machine, run it on the operator's host behind a reverse proxy that terminates TLS,
such as HAProxy, nginx or Caddy, and tell it the origin the proxy serves:

```sh
wherry operator view --dir /srv/wherry/operator --port 8440 --external-url https://wherry-view.example.com
```

The command prints `https://wherry-view.example.com/#t=...`. The view accepts
`wherry-view.example.com` as `Host` and the external URL as `Origin`. It also
accepts `127.0.0.1:8440` and `localhost:8440`. Another host, origin or an
invalid cookie gets 403.

Pass the client's `Host` through exactly as the authority of
`--external-url`. The comparison uses the header as sent. A `:443` suffix is
therefore different from the bare name. Forwarded headers such as
`X-Forwarded-Host` are ignored. The external URL must be an origin with no
path, query or fragment.

The stream is a long request, so raise the proxy's tunnel and server timeouts above the view's 15-second keep-alive,
for example in HAProxy:

```
frontend view
    bind :443 ssl crt /etc/haproxy/view.pem
    default_backend view

backend view
    timeout server 1h
    timeout tunnel 1h
    server local 127.0.0.1:8440
```

The token is one shared secret. It guards every tenant's status messages,
transcript lines and prompts in the window. For several users, authenticate at the proxy
with accounts or single sign-on. Give the printed address only to those
users. The view's cookie proves only that the browser presented the token.

## The cookie

The cookie is named `wherry-view-<port>`, is host-only with no `Domain`, has `Path=/`, `HttpOnly` and
`SameSite=Strict`, and is `Secure` when `--external-url` is https. Its value is a session ID the server issued,
never the token. Cookies are not isolated by port, so on the same browser every other service on `127.0.0.1` or on
the external host receives it too: that residual is why the value is a session ID good for this view alone and why
the name carries the port. Every response carries a Content-Security-Policy that allows the page's own assets only, no
inline script and no framing: `default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src
'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'`. The page's own response adds a nonce to
`style-src`, 128 bits from `crypto/rand` drawn for each response and written into `<meta name="csp-nonce">` as well,
since the page's components inject their styles at runtime; `script-src` never carries a nonce or `'unsafe-inline'`.
Every response is `Cache-Control: no-store` with `Referrer-Policy: no-referrer`, except the files under `/assets/`,
whose names carry a hash of their content and which are `Cache-Control: public, max-age=31536000, immutable`; the page
itself and every API response stay `no-store`.

## The page

[Terms](concepts.md#terms) defines each word the page shows.

The page is a map of the cluster. Hosts sit on the left, grouped by tenant. The broker sits in the centre. Each pool
is a box on the right holding its receivers, with the key custodian named under them. Each storage node sits beside
the pools that use it. Every node is shown, idle or not. An open run is a dot moving along its link. Older failures
show as a count on the link.

Each receiver's ring takes one colour, the first that applies:

| Ring | Meaning |
| --- | --- |
| grey | the receiver has ended |
| red | the receiver is `silent` (never advertised) or `stale`, or a run on it failed in the last 15 minutes |
| amber | the receiver is `live` and `not claiming`, or its pool is suspended |
| green | the receiver is `live` |
| grey | any other status |

A host's ring is red for a failure on it in the last 15 minutes, green while it has an open run, grey when idle.
The broker and each storage node have no health of their own and stay grey; a storage node with outputs not returned
carries a warning badge.

The strip above the map shows the window, when the model was last updated and the runs by state. A scrubber runs
along the window. Dragging it replays the runs as they stood at that moment, recomputed in the page from the runs
listed, and pauses updates until `Back to current`. Play steps from the moment shown to the next event, a run's
admission, its end or the end of a failed run's red ring, one step a second, skipping the gaps between; events in the
same second are one step. Pause stops, and a drag pauses at the dragged moment. After the last event playback returns
to the present, as a drag to the end does. Receiver status and health, capacity totals, the key custodian and lag have
no history, so they show the present, dimmed and described as `current`. A run between its admission and its end shows
as `task_state_working`: its stage changes are not replayed. When a cap that
drops runs cut the window short, the band before the oldest kept run
is marked incomplete; a topic marked `start expired` marks the whole band.

Every other screen is a drawer beside the map.

| Drawer | Shows |
| --- | --- |
| pool | its health; whether it is suspended; tenants, storage, delivery limit, share-group state, lag and open runs; each receiver with a capacity ring; the key custodian's receiver, key ID, the time and reason of its latest snapshot, with its signer; profiles; runs by state, failure class and start failure; runs out of attempts |
| receiver | its health, status and last advertisement; its gate; capacity and in flight; its pool; profiles; the runs it holds, stale ones marked, with the unidentified remainder counted; runs by state, failure class and start failure |
| host | its tenant; `ended` when it has ended; its runs in the window, newest first, with each run's state |
| broker | each node's address, role and listeners; the wherry topics with their offsets, each marked when missing, `start expired` or in error |
| storage | endpoint, bucket, pools, runs, outputs, bytes, outputs not returned and failed runs |
| run list | the runs of the window, newest first, filtered by state, tenant, pool, receiver, host and agent and searched by run ID |
| run | its state, attempt, duration, class and failure reason; its path from admission through claim decision, key request and answer or refusal, start failure, start, working updates, terminal, cancels and result, each step with its signer and any message in line; its outputs tagged inline or storage, with the outputs declared but not returned; its transcript; on request, its trace as a waterfall of spans with each marker noted; its prompt, read when the Prompt tab is selected: the text the host sent, without the receiver's preamble, its size, and each input's name and size, or `Not claimed`, `Not retained` or `Invalid` |

The transcript opens at its tail. It pages back on request and follows an open run. The receiver's status messages
sit in line at their times. A line cut at 16 KiB, a binary line, an oversize line and an empty line are each
marked. An attempt change is a divider. A reset reloads from the tail. Every value is rendered as text, output names,
messages, lines and prompt text included. Each line's text sits in a `bdi`, so a bidi control or line break in agent text cannot
imitate a neighbouring row's prefix. A redaction marker is shown muted.

The header's info button opens a panel on the model. While scrubbing it gives Start, End and Duration for the moment
shown, and Runs as replayed to it unless the run list was cut; the other rows have no history and are left out.

| Row | Shows |
|---|---|
| Start | The start of the window. |
| End | `current` when not scrubbing; the moment shown while scrubbing. |
| Duration | From Start to End. |
| Loaded | When the view finished reading its history from Kafka. |
| Runs | The runs in the window, and how many the page lists when the list was cut to fit the response. |
| Records waiting | Records held for a key or for their run to appear, each for up to 10 minutes. |
| Unreadable, Refused, Mismatched, Expired or Retracted records; Refused transcript chunks; Retracted transcript indexes; Invalid tasks | Records not applied, by reason, when any were. |
| Runs dropped, Run histories cut, Progress notes dropped, Digests dropped, Waiting records dropped, Topics not followed, Oversized records, Responses cut, Updates cut, Sessions dropped, Transcripts cut, Traces cut, Reads turned away, Cached reads dropped | A [bound](#bounds) reached, with how often, when it was. |
| Errors | Errors since the view started, counted to 10; the view's log has each one. |

The page is built from `internal/view/web` with Elastic's EUI components and embedded in the binary; it loads nothing
from outside its own origin. `@elastic/eui`, `@elastic/eui-theme-borealis` and `@elastic/eui-theme-common` are used
under the Elastic License 2.0; every other bundled package is under the MIT, BSD, ISC, Apache 2.0, MPL 2.0 or, for the
Inter and Roboto Mono fonts, SIL Open Font License. The licence and notice texts of every bundled package are in
`THIRD_PARTY_NOTICES` in each release archive, generated by the build.
