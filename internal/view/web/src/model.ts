import type { BoundHit, Custodian, Model, Pool, Receiver, RunSummary } from './types';
import type { HealthColor } from './format';
import { clock, clockSeconds, grouped, rel } from './format';

// recentMs is the design setting for a red ring: a failure on the node within this long of the moment shown.
export const recentMs = 15 * 60 * 1000;

export const admittedAt = (r: RunSummary): number => Date.parse(r.admitted || r.first);

// replay is the runs as they stood at t: admitted by t, and in flight unless terminal by t. At the live moment the
// list is the server's own.
export function replay(runs: RunSummary[], t: number | null): RunSummary[] {
  if (t === null) {
    return runs;
  }
  const out: RunSummary[] = [];
  for (const r of runs) {
    if (admittedAt(r) > t) {
      continue;
    }
    if (r.terminal && Date.parse(r.last) <= t) {
      out.push(r);
      continue;
    }
    out.push({ ...r, state: 'TASK_STATE_WORKING', terminal: false, class: undefined, stage: 'working', last: new Date(Math.min(Date.parse(r.last), t)).toISOString() });
  }
  return out;
}

export interface Tally {
  hostRuns: Record<string, number>;
  hostWorking: Record<string, number>;
  receiverWorking: Record<string, number>;
  receiverFailed: Record<string, number>;
  poolFailed: Record<string, number>;
  recentHost: Record<string, true>;
  recentReceiver: Record<string, true>;
  recentPool: Record<string, true>;
  byState: Record<string, number>;
}

// The key a run with no host tallies under.
export const noHost = '?';

// tally is one pass over the runs for every per-node number the map needs; recent failures are those within recentMs
// of t, the moment shown.
export function tally(runs: RunSummary[], t: number): Tally {
  const out: Tally = { hostRuns: {}, hostWorking: {}, receiverWorking: {}, receiverFailed: {}, poolFailed: {}, recentHost: {}, recentReceiver: {}, recentPool: {}, byState: {} };
  const inc = (m: Record<string, number>, k: string) => {
    m[k] = (m[k] || 0) + 1;
  };
  for (const r of runs) {
    const h = r.host || noHost;
    const rcv = r.receiver || '';
    inc(out.hostRuns, h);
    inc(out.byState, r.state);
    if (!r.terminal) {
      inc(out.hostWorking, h);
      inc(out.receiverWorking, rcv);
    }
    if (r.state === 'TASK_STATE_FAILED') {
      inc(out.receiverFailed, rcv);
      inc(out.poolFailed, r.pool);
      if (t - Date.parse(r.last) <= recentMs) {
        out.recentHost[h] = true;
        out.recentReceiver[rcv] = true;
        out.recentPool[r.pool] = true;
      }
    }
  }
  return out;
}

export interface Health {
  color: HealthColor;
  label: string;
}

// receiverHealth is a receiver's ring, in the legend's order of severity; the status and the gate are the server's own
// words.
export function receiverHealth(r: Receiver, pool: Pool | undefined, tally: Tally): Health {
  if (r.status === 'ended' || r.ended) {
    return { color: 'subdued', label: 'ended' };
  }
  if (r.status === 'silent' || r.status === 'stale') {
    return { color: 'danger', label: r.status };
  }
  if (tally.recentReceiver[r.name]) {
    return { color: 'danger', label: 'failed runs in the last 15 min' };
  }
  if (r.gated) {
    return { color: 'warning', label: 'not claiming: ' + r.gated };
  }
  if (pool?.suspended) {
    return { color: 'warning', label: 'pool suspended' };
  }
  if (r.status === 'live') {
    return { color: 'success', label: 'live' };
  }
  return { color: 'subdued', label: r.status };
}

// poolHealth is the pool's own line: the worst of its receivers' states, then its own suspension.
export function poolHealth(pool: Pool, receivers: Receiver[], tally: Tally): Health {
  if (tally.recentPool[pool.name]) {
    return { color: 'danger', label: 'failed runs in the last 15 min' };
  }
  const notAdvertising = receivers.find((r) => r.status === 'stale' || r.status === 'silent');
  if (notAdvertising) {
    return { color: 'danger', label: notAdvertising.name + ' ' + notAdvertising.status };
  }
  if (pool.suspended) {
    return { color: 'warning', label: 'suspended' };
  }
  const gated = receivers.find((r) => r.gated);
  if (gated) {
    return { color: 'warning', label: gated.name + ' not claiming: ' + gated.gated };
  }
  return { color: 'success', label: 'ready' };
}

export interface ReceiverLine {
  health: string;
  gate: string;
  status: string;
}

// receiverLine is what the receiver drawer prints of a receiver's state, each word once: the health label unless it
// is the status, the gate unless the health label already gives it, and the status.
export function receiverLine(r: Receiver, health: Health): ReceiverLine {
  const gate = r.gated && health.label !== 'not claiming: ' + r.gated ? 'not claiming: ' + r.gated : '';
  return { health: health.label === r.status ? '' : health.label, gate, status: r.status };
}

// capacityText is a receiver's claimed runs against its capacity, split around the capacity, which is not replayed:
// its advertised in flight when current, and the replayed tally of its open runs while scrubbing.
export function capacityText(n: number, capacity: number, scrubbing: boolean): [string, string, string] {
  return scrubbing ? [n + ' open · capacity ', String(capacity), ''] : [n + ' of ', String(capacity), ' in flight'];
}

// modeText is the header's word for the moment shown.
export function modeText(t: number | null, playing: boolean, rebuilt: boolean): string {
  if (t !== null) {
    return (playing ? 'Playing at ' : 'Paused at ') + clockSeconds(t) + ' UTC';
  }
  return rebuilt ? 'Current' : 'Loading';
}

// The caps that drop whole runs from the window, of the names internal/view/snapshot.go capNames holds; the run_* caps
// cut one run and show on its truncated, the rest cut a response or a scan.
const runDroppingCaps = ['runs', 'events', 'attempts', 'echoes', 'cancels', 'opens', 'bytes'];

export interface Bounds {
  cut: boolean;
  cutBy: string[];
}

export function bounds(hits: BoundHit[]): Bounds {
  const cutBy = hits.filter((b) => runDroppingCaps.includes(b.name)).map((b) => b.name);
  return { cut: cutBy.length > 0, cutBy };
}

// windowNote is the banner over the map.
export function windowNote(m: Model): string {
  const parts: string[] = [];
  const from = bounds(m.bounds || []).cut ? incompleteBefore(m) : null;
  if (from !== null) {
    parts.push('Runs before ' + clock(from) + ' UTC dropped');
  }
  if (m.truncated) {
    parts.push('Newest ' + grouped(m.runs.length) + ' of ' + grouped(m.runs_total) + ' runs listed');
  }
  return parts.join(' · ');
}

// incompleteBefore is the moment before which the window is incomplete: the oldest kept run when runs were dropped,
// or the window's start when a topic predates the log; null when nothing marks the window.
export function incompleteBefore(m: Model): number | null {
  if (bounds(m.bounds || []).cut && m.runs.length) {
    return m.runs.reduce((min, r) => Math.min(min, admittedAt(r)), Infinity);
  }
  if ((m.topics || []).some((t) => t.predates_log)) {
    return Date.parse(m.window_start);
  }
  return null;
}

export const lagText = (p: Pool): string => {
  switch (p.lag.status) {
    case 'ok':
      return p.lag.records + ' records behind';
    case 'zero':
      return 'none';
    case 'unavailable':
      return 'unavailable';
    case 'error':
      return 'error' + (p.lag.error ? ': ' + p.lag.error : '');
    default:
      return '[other]';
  }
};

export const lagShort = (p: Pool): string =>
  p.lag.status === 'ok' || p.lag.status === 'zero' ? 'lag ' + (p.lag.records || 0) : 'lag ' + p.lag.status;

// byStateOf is the counts by state the drawers show: the server's at the live moment, recomputed from the replayed
// runs while scrubbing.
export function byStateOf(server: Record<string, number> | undefined, runs: RunSummary[], scrubbing: boolean): Record<string, number> {
  if (!scrubbing) {
    return server || {};
  }
  const out: Record<string, number> = {};
  for (const r of runs) {
    out[r.state] = (out[r.state] || 0) + 1;
  }
  return out;
}

export function byClassOf(server: Record<string, number> | undefined, runs: RunSummary[], scrubbing: boolean): Record<string, number> {
  if (!scrubbing) {
    return server || {};
  }
  const out: Record<string, number> = {};
  for (const r of runs) {
    if (r.class) {
      out[r.class] = (out[r.class] || 0) + 1;
    }
  }
  return out;
}

export interface Filters {
  q?: string;
  state?: string;
  tenant?: string;
  pool?: string;
  receiver?: string;
  host?: string;
  agent?: string;
}

export const filterKeys = ['state', 'tenant', 'pool', 'receiver', 'host', 'agent'] as const;
export type FilterKey = (typeof filterKeys)[number];

// none is the filter value for a run with no host, receiver or agent.
export const none = '__none';

export const filterValue = (r: RunSummary, k: FilterKey): string => r[k] || none;

export function matches(r: RunSummary, f: Filters, skip?: FilterKey): boolean {
  for (const k of filterKeys) {
    if (k !== skip && f[k] && filterValue(r, k) !== f[k]) {
      return false;
    }
  }
  return !f.q || r.id.includes(f.q.trim());
}

export const activeFilters = (f: Filters): number => filterKeys.filter((k) => f[k]).length + (f.q ? 1 : 0);

// eventSteps are the moments in (from, to] at which the replayed picture changes: admissions, terminal ends and the
// ends of failed runs' red rings. Each second is one step, on its latest event so that every event of the second shows;
// a coarser step would never show a run that starts and ends within it as working.
export function eventSteps(runs: RunSummary[], from: number, to: number): number[] {
  const latest = new Map<number, number>();
  const add = (ms: number) => {
    if (ms > from && ms <= to) {
      const second = Math.floor(ms / 1000);
      latest.set(second, Math.max(ms, latest.get(second) ?? ms));
    }
  };
  for (const r of runs) {
    add(admittedAt(r));
    if (r.terminal) {
      add(Date.parse(r.last));
    }
    if (r.state === 'TASK_STATE_FAILED') {
      add(Date.parse(r.last) + recentMs);
    }
  }
  return [...latest.values()].sort((a, b) => a - b);
}

export const beatMs = 1000;

// Playback is the moment shown while scrubbing and whether it plays; a null t is live.
export interface Playback {
  t: number | null;
  playing: boolean;
}

export type PlayEvent = { k: 'play' } | { k: 'pause' } | { k: 'beat' } | { k: 'drag'; t: number | null } | { k: 'live' };

const live: Playback = { t: null, playing: false };

// playback moves through the steps: play and beat go to the next step after t, and past the last step to live.
export function playback(state: Playback, event: PlayEvent, steps: number[]): Playback {
  switch (event.k) {
    case 'play':
    case 'beat': {
      if (event.k === 'beat' && !state.playing) {
        return state;
      }
      const t = state.t;
      const next = t === null ? undefined : steps.find((s) => s > t);
      return next === undefined ? live : { t: next, playing: true };
    }
    case 'pause':
      return { t: state.t, playing: false };
    case 'drag':
      return { t: event.t, playing: false };
    case 'live':
      return live;
  }
}

// The info panel's row for each counter and cap, shown when it is not zero; caps sharing a label are summed.
const skipped: [string, string][] = [
  ['undecodable', 'Unreadable records'],
  ['refused', 'Refused records'],
  ['mismatched', 'Mismatched records'],
  ['expired', 'Expired records'],
  ['retracted', 'Retracted records'],
  ['transcript_refused', 'Refused transcript chunks'],
  ['transcript_retracted', 'Retracted transcript indexes'],
  ['task_invalid', 'Invalid tasks'],
];

const limitPhrases: [string[], string][] = [
  [['runs', 'events', 'attempts', 'echoes', 'cancels', 'opens', 'bytes'], 'Runs dropped'],
  [['run_events', 'run_attempts', 'run_echoes', 'run_cancels', 'run_opens', 'run_bytes'], 'Run histories trimmed'],
  [['progress'], 'Progress notes dropped'],
  [['digests'], 'Digests dropped'],
  [['pending'], 'Waiting records dropped'],
  [['cursors'], 'Topics not followed'],
  [['record_bytes'], 'Oversized records'],
  [['response_bytes'], 'Responses cut'],
  [['event_bytes'], 'Updates cut'],
  [['sessions'], 'Sessions dropped'],
  [['transcript_bytes', 'transcript_records', 'transcript_scan', 'transcript_lines'], 'Transcripts cut'],
  [['trace_bytes', 'trace_records', 'trace_spans', 'trace_forest', 'trace_scan', 'trace_links'], 'Traces cut'],
  [['transcript_scans', 'trace_scans'], 'Reads turned away'],
  [['transcript_runs', 'trace_runs'], 'Cached reads dropped'],
];

// The counts the info panel reads in a row of their own or not at all.
const ownRow = ['pending', 'duplicates', 'rekeys', 'transcript_skipped', 'transcript_evicted', 'transcript_rebound'];

export interface ModelRow {
  title: string;
  lines: string[];
}

const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

const day = (ms: number): string => {
  const d = new Date(ms);
  return d.getUTCDate() + ' ' + months[d.getUTCMonth()];
};

const span = (ms: number): string => {
  const min = Math.round(ms / 60000);
  const h = Math.floor(min / 60);
  return h ? h + ' h' + (min % 60 ? ' ' + (min % 60) + ' min' : '') : min + ' min';
};

// custodianRows are the pool drawer's key custodian rows, from its latest snapshot: the time of the snapshot is when the
// key was updated, which a contested snapshot or a re-sign does without a rotation. Its suspension is the pool's.
export const custodianRows = (c: Custodian, now: number): ModelRow[] => [
  { title: 'Receiver', lines: [c.receiver] },
  { title: 'Key ID', lines: [c.key_id] },
  { title: 'Updated', lines: [rel(now, c.at)] },
  { title: 'Reason', lines: [c.reason] },
];

// modelRows are the info panel's rows. While scrubbing, at is the moment shown and the runs replayed to it, and only
// the rows that hold at that moment are given: the counts have no history, and a cut list lacks the older runs. Caps
// share the counts map, so a cap shows only as a cap; a name not known here shows as itself.
export function modelRows(m: Model, now: number, at: { t: number; runs: number } | null): ModelRow[] {
  const w0 = Date.parse(m.window_start);
  if (at) {
    return [
      { title: 'Start', lines: [day(w0) + ' ' + clock(w0) + ' UTC'] },
      { title: 'End', lines: [day(at.t) + ' ' + clockSeconds(at.t) + ' UTC'] },
      { title: 'Duration', lines: [span(at.t - w0)] },
      ...(m.truncated ? [] : [{ title: 'Runs', lines: [grouped(at.runs)] }]),
    ];
  }
  const counts = m.counts || {};
  const hits = m.bounds || [];
  const listed = limitPhrases.flatMap(([names]) => names);
  const caps = new Set([...listed, ...hits.map((b) => b.name)]);
  const n = (name: string) => counts[name] || 0;
  const counted = skipped.map(([name]) => name);
  const rows = (pairs: [string, number][]): ModelRow[] => pairs.filter(([, v]) => v).map(([title, v]) => ({ title, lines: [grouped(v)] }));
  const other = Object.keys(counts)
    .filter((k) => !counted.includes(k) && !ownRow.includes(k) && !caps.has(k))
    .sort()
    .map((k): [string, number] => [k, n(k)]);
  const limits = limitPhrases.map(([names, label]): [string, number] => [label, hits.filter((b) => names.includes(b.name)).reduce((sum, b) => sum + b.hits, 0)]);
  const unlisted = hits.filter((b) => !listed.includes(b.name)).map((b): [string, number] => [b.name, b.hits]);
  return [
    { title: 'Start', lines: [day(w0) + ' ' + clock(w0) + ' UTC'] },
    { title: 'End', lines: ['current'] },
    { title: 'Duration', lines: [span(now - w0)] },
    { title: 'Loaded', lines: [m.rebuilt ? rel(now, m.rebuilt_at) : 'loading'] },
    { title: 'Runs', lines: [grouped(m.runs_total) + (m.truncated ? ' (' + grouped(m.runs.length) + ' shown)' : '')] },
    { title: 'Records waiting', lines: [grouped(n('pending'))] },
    ...rows(skipped.map(([name, label]): [string, number] => [label, n(name)])),
    ...rows(other),
    ...rows(limits),
    ...rows(unlisted),
    // The view keeps its last 10 errors (view.go), so a full list may stand for more.
    { title: 'Errors', lines: [(m.errors?.length ?? 0) >= 10 ? '10+' : String(m.errors?.length ?? 0)] },
  ];
}
