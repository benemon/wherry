import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { bounds, byStateOf, capacityText, custodianRows, eventSteps, incompleteBefore, lagText, matches, modeText, modelRows, playback, poolHealth, receiverHealth, receiverLine, replay, tally, windowNote } from './model';
import type { Playback } from './model';
import type { Model, RunDetail, RunSummary } from './types';
import { clock } from './format';

const read = <T>(name: string): T => JSON.parse(readFileSync(new URL('../fixtures/' + name, import.meta.url), 'utf8')) as T;

const model = read<Model>('model.json');
const failed = read<RunDetail>('run-failed.json');

const now = Date.parse(model.now);
const pool = (name: string) => model.pools.find((p) => p.name === name);
const receiver = (name: string) => model.receivers.find((r) => r.name === name)!;

describe('receiver health', () => {
  const t = tally(model.runs, now);

  it('reads the gate from receivers[].gated, not from the offers', () => {
    const r = receiver('nomad-1');
    expect(r.gated).toBe('draining');
    expect(r.offers.every((o) => !('gated' in o))).toBe(true);
    // nomad-1 has a failed run 3 minutes ago, so its ring is red; with that failure aged out it is amber for its gate.
    expect(receiverHealth(r, pool('nomad'), t).color).toBe('danger');
    const later = tally(model.runs, now + 20 * 60 * 1000);
    expect(receiverHealth(r, pool('nomad'), later)).toEqual({ color: 'warning', label: 'not claiming: draining' });
    const ungated = { ...r, gated: undefined };
    expect(receiverHealth(ungated, pool('openshift'), later)).toEqual({ color: 'success', label: 'live' });
  });

  it('is red for stale and silent, by the status the server gives', () => {
    const t0 = tally([], now);
    expect(receiverHealth(receiver('openshift-1'), pool('openshift'), t0)).toEqual({ color: 'danger', label: 'stale' });
    const silent = receiver('systemd-1');
    expect(silent.last_advertised).toBeUndefined();
    expect(receiverHealth(silent, pool('systemd'), t0)).toEqual({ color: 'danger', label: 'silent' });
  });

  it('is amber for a suspended pool and grey when ended', () => {
    const t0 = tally([], now);
    expect(receiverHealth({ ...receiver('systemd-1'), status: 'live' }, pool('systemd'), t0)).toEqual({ color: 'warning', label: 'pool suspended' });
    expect(receiverHealth(receiver('nomad-2'), pool('nomad'), t0).color).toBe('subdued');
  });

  it('shows a custodian suspended only as its pool, which is suspended too', () => {
    for (const c of model.custodians) {
      expect(!!c.suspended).toBe(!!pool(c.pool)!.suspended);
    }
    const t0 = tally([], now);
    expect(poolHealth(pool('systemd')!, [], t0)).toEqual({ color: 'warning', label: 'suspended' });
    expect(poolHealth(pool('nomad')!, [{ ...receiver('nomad-1'), status: 'live' }], t0)).toEqual({ color: 'warning', label: 'nomad-1 not claiming: draining' });
    expect(poolHealth(pool('openshift')!, [receiver('openshift-1')], t0)).toEqual({ color: 'danger', label: 'openshift-1 stale' });
  });

  it('counts a failure as recent only within 15 minutes of the moment shown', () => {
    expect(t.recentReceiver['nomad-1']).toBe(true);
    expect(t.recentReceiver['openshift-1']).toBeUndefined();
    expect(t.receiverFailed['openshift-1']).toBe(1);
  });
});

describe('bounds', () => {
  it('tells the caps that drop runs from the rest', () => {
    expect(bounds(model.bounds)).toEqual({ cut: true, cutBy: ['runs'] });
    expect(bounds([{ name: 'transcript_scan', hits: 1 }, { name: 'sessions', hits: 2 }]).cut).toBe(false);
    expect(bounds([{ name: 'bytes', hits: 1 }]).cutBy).toEqual(['bytes']);
  });

  it('marks the window incomplete before the oldest kept run, or from its start when a topic predates the log', () => {
    const oldest = Math.min(...model.runs.map((r) => Date.parse(r.admitted || r.first)));
    expect(incompleteBefore(model)).toBe(oldest);
    expect(incompleteBefore({ ...model, bounds: [] })).toBe(Date.parse(model.window_start));
    expect(incompleteBefore({ ...model, bounds: [], topics: [] })).toBeNull();
  });

  it('says runs_total is the runs kept and shows the truncated list as newest N of total', () => {
    expect(model.truncated).toBe(true);
    expect(model.runs_total).toBe(model.runs.length);
    expect(windowNote(model)).toBe('Runs before ' + clock(incompleteBefore(model)!) + ' UTC dropped · Newest 7 of 7 runs listed');
    expect(windowNote({ ...model, truncated: undefined, bounds: [{ name: 'transcript_scan', hits: 1 }] })).toBe('');
    expect(windowNote({ ...model, bounds: [], truncated: undefined })).toBe('');
  });
});

describe('contract states', () => {
  it('shows pool no_terminal, lag error and unavailable', () => {
    expect(pool('nomad')!.no_terminal).toBe(1);
    expect(lagText(pool('openshift')!)).toBe('error: timeout');
    expect(lagText(pool('systemd')!)).toBe('unavailable');
  });

  it('carries the topic states and the model errors', () => {
    expect(model.topics.map((t) => t.missing || t.predates_log || t.error || false)).toEqual([false, true, true, 'timeout']);
    expect(model.errors).toEqual(['timeout']);
  });

  it('takes the failure reason from the run detail with its truncated flag', () => {
    expect(failed.reason).toMatch(/^agent exited/);
    const terminal = failed.attempts[1].events.find((e) => e.kind === 'terminal')!;
    expect(terminal.truncated).toBe(true);
    expect(failed.result!.not_returned).toEqual([
      { name: 'reports/integration/report.md', size: 2048, reason: 'missing' },
      { name: '(invalid name)', size: 0, reason: 'invalid name' },
    ]);
    expect(failed.storage_unknown).toBe(true);
    expect(failed.cancels).toHaveLength(1);
    expect(failed.attempts[0].start_failure?.class).toBe('dispatch');
    expect(failed.opens[0].answer).toBe('refusal');
    expect(failed.opens[0].reason).toBe('pool suspended');
  });
});

describe('the run list filters', () => {
  it('match by state, by a name and by the placeholder for a missing one, and search by run ID', () => {
    expect(model.runs.filter((r) => matches(r, { state: 'TASK_STATE_FAILED' }))).toHaveLength(2);
    expect(model.runs.filter((r) => matches(r, { host: 'laptop-1', pool: 'nomad' }))).toHaveLength(3);
    expect(model.runs.filter((r) => matches(r, { host: '__none' })).map((r) => r.state)).toEqual(['TASK_STATE_REJECTED']);
    expect(model.runs.filter((r) => matches(r, { q: failed.id.slice(4, 12) }))).toEqual([model.runs[1]]);
    expect(model.runs.filter((r) => matches(r, { state: 'TASK_STATE_FAILED' }, 'state'))).toHaveLength(model.runs.length);
  });
});

describe('scrubbing', () => {
  it('replays the runs admitted by t and not yet terminal, and recomputes the counts from them', () => {
    const t = now - 5 * 60 * 1000;
    const at = replay(model.runs, t);
    const failedRun = at.find((r) => r.id === failed.id)!;
    expect(failedRun.state).toBe('TASK_STATE_WORKING');
    expect(failedRun.terminal).toBe(false);
    const released = model.runs.find((r) => r.stage === 'released')!;
    expect(at.find((r) => r.id === released.id)?.state).toBe('TASK_STATE_WORKING');
    expect(replay(model.runs, now - 38 * 60 * 1000).map((r) => r.id)).not.toContain(model.runs[0].id);
    expect(byStateOf(pool('nomad')!.by_state, at, false)).toBe(pool('nomad')!.by_state);
    expect(byStateOf(pool('nomad')!.by_state, at.filter((r) => r.pool === 'nomad'), true)).toEqual({ TASK_STATE_WORKING: 3, TASK_STATE_CANCELED: 1, TASK_STATE_REJECTED: 1 });
    expect(replay(model.runs, null)).toBe(model.runs);
  });
});

describe('playback', () => {
  const at = (hhmmss: string) => Date.parse('2026-11-24T' + hhmmss + 'Z');
  const run = (id: string, admitted: string, last: string, state: string, terminal: boolean): RunSummary =>
    ({ ...model.runs[0], id, admitted: '2026-11-24T' + admitted + 'Z', first: '2026-11-24T' + admitted + 'Z', last: '2026-11-24T' + last + 'Z', state, terminal });
  const runs = [
    run('a', '10:00:10', '10:00:40', 'TASK_STATE_COMPLETED', true),
    run('b', '10:00:20', '10:05:00', 'TASK_STATE_FAILED', true),
    run('c', '10:02:00', '10:30:00', 'TASK_STATE_WORKING', false),
    run('d', '10:03:00', '10:04:30', 'TASK_STATE_CANCELED', true),
    run('e', '10:03:00.500', '10:03:00.900', 'TASK_STATE_COMPLETED', true),
  ];

  it('steps through admissions, terminal ends and failed-ring ends, each second on its latest event', () => {
    expect(eventSteps(runs, at('09:00:00'), at('11:00:00'))).toEqual([
      at('10:00:10'), at('10:00:20'), at('10:00:40'), at('10:02:00'), at('10:03:00.900'), at('10:04:30'), at('10:05:00'), at('10:20:00'),
    ]);
    // A run shorter than a minute shows as working at its admission's step.
    expect(replay(runs, at('10:00:10')).find((r) => r.id === 'a')!.terminal).toBe(false);
    // A run admitted and ended in the same second shows as ended only.
    expect(replay(runs, at('10:03:00.900')).find((r) => r.id === 'e')!.terminal).toBe(true);
  });

  it('keeps to (from, to] and gives an unfinished run no end', () => {
    expect(eventSteps(runs, at('10:02:00'), at('10:05:00'))).toEqual([at('10:03:00.900'), at('10:04:30'), at('10:05:00')]);
    expect(eventSteps(runs.slice(2, 3), at('09:00:00'), at('11:00:00'))).toEqual([at('10:02:00')]);
  });

  const steps = [at('10:00:40'), at('10:02:00'), at('10:03:00')];
  const paused: Playback = { t: at('10:01:00'), playing: false };

  it('plays from the first step after the moment shown at once, then one step per beat', () => {
    const playing = playback(paused, { k: 'play' }, steps);
    expect(playing).toEqual({ t: at('10:02:00'), playing: true });
    expect(playback(playing, { k: 'beat' }, steps)).toEqual({ t: at('10:03:00'), playing: true });
  });

  it('stops on pause, ignores a beat while paused and pauses at a dragged moment', () => {
    const playing = { t: at('10:02:00'), playing: true };
    expect(playback(playing, { k: 'pause' }, steps)).toEqual({ t: at('10:02:00'), playing: false });
    expect(playback({ t: at('10:02:00'), playing: false }, { k: 'beat' }, steps)).toEqual({ t: at('10:02:00'), playing: false });
    expect(playback(playing, { k: 'drag', t: at('10:00:00') }, steps)).toEqual({ t: at('10:00:00'), playing: false });
    expect(playback(playing, { k: 'drag', t: null }, steps)).toEqual({ t: null, playing: false });
    expect(playback(playing, { k: 'live' }, steps)).toEqual({ t: null, playing: false });
  });

  it('returns to live after the last step, and at once with no step left', () => {
    expect(playback({ t: at('10:03:00'), playing: true }, { k: 'beat' }, steps)).toEqual({ t: null, playing: false });
    expect(playback({ t: at('10:03:00'), playing: false }, { k: 'play' }, steps)).toEqual({ t: null, playing: false });
    expect(playback({ t: now, playing: false }, { k: 'play' }, eventSteps(model.runs, now, now))).toEqual({ t: null, playing: false });
  });
});

describe('the info panel', () => {
  const rows = (m: Model) => Object.fromEntries(modelRows(m, now, null).map((r) => [r.title, r.lines]));

  it('gives labels and values only, in order, and not the version or duplicates', () => {
    const got = modelRows(model, now, null);
    expect(JSON.stringify(got)).not.toMatch(/version|\bv7\b|duplicate|159/i);
    expect(got).toEqual([
      { title: 'Start', lines: ['23 Nov 17:51 UTC'] },
      { title: 'End', lines: ['current'] },
      { title: 'Duration', lines: ['24 h'] },
      { title: 'Loaded', lines: ['3 h ago'] },
      { title: 'Runs', lines: ['7 (7 shown)'] },
      { title: 'Records waiting', lines: ['0'] },
      { title: 'Retracted records', lines: ['2'] },
      { title: 'Runs dropped', lines: ['3'] },
      { title: 'Transcripts cut', lines: ['1'] },
      { title: 'Errors', lines: ['1'] },
    ]);
  });

  it('while scrubbing gives only what holds at the moment shown', () => {
    const w0 = Date.parse(model.window_start);
    const at = (t: number, runs: number, m: Model = model) => Object.fromEntries(modelRows(m, now, { t, runs }).map((r) => [r.title, r.lines]));
    const r = at(w0 + (3 * 60 + 25) * 60000, 2, { ...model, truncated: false });
    expect(r).toEqual({ Start: ['23 Nov 17:51 UTC'], End: ['23 Nov 21:16:00 UTC'], Duration: ['3 h 25 min'], Runs: ['2'] });
    expect(at(w0 + 40 * 60000, 0, { ...model, truncated: false }).Duration).toEqual(['40 min']);
    expect(Object.keys(at(w0 + 60 * 60000, 2))).toEqual(['Start', 'End', 'Duration']);
  });

  it('reads the runs, the load and the waiting records', () => {
    const r = rows({ ...model, runs_total: 9, truncated: false, rebuilt: false, counts: { pending: 3 }, bounds: [], errors: [] });
    expect(r).toEqual({ Start: ['23 Nov 17:51 UTC'], End: ['current'], Duration: ['24 h'], Loaded: ['loading'], Runs: ['9'], 'Records waiting': ['3'], Errors: ['0'] });
    expect(rows({ ...model, errors: Array(12).fill('x') }).Errors).toEqual(['10+']);
  });

  it('gives each counter a row of its own when not zero, ignores the internal ones and shows an unknown one by its name', () => {
    const counts = { undecodable: 1, refused: 2, mismatched: 3, expired: 4, transcript_refused: 5, transcript_retracted: 6, task_invalid: 15, retracted: 7, rekeys: 8, transcript_skipped: 9, transcript_evicted: 10, transcript_rebound: 11, duplicates: 12, pending: 13, novel: 14, zero: 0 };
    const got = modelRows({ ...model, counts, bounds: [], errors: [] }, now, null).slice(6, -1);
    expect(got).toEqual([
      { title: 'Unreadable records', lines: ['1'] },
      { title: 'Refused records', lines: ['2'] },
      { title: 'Mismatched records', lines: ['3'] },
      { title: 'Expired records', lines: ['4'] },
      { title: 'Retracted records', lines: ['7'] },
      { title: 'Refused transcript chunks', lines: ['5'] },
      { title: 'Retracted transcript indexes', lines: ['6'] },
      { title: 'Invalid tasks', lines: ['15'] },
      { title: 'novel', lines: ['14'] },
    ]);
  });

  it('gives each limit one row with the hits of its caps summed, and caps only there', () => {
    const bounds = [
      { name: 'runs', hits: 1 },
      { name: 'bytes', hits: 2 },
      { name: 'run_events', hits: 4 },
      { name: 'pending', hits: 5 },
      { name: 'transcript_scans', hits: 6 },
      { name: 'trace_scans', hits: 7 },
      { name: 'response_bytes', hits: 8 },
      { name: 'new_cap', hits: 9 },
    ];
    const counts = { runs: 1, bytes: 2, run_events: 4, transcript_scans: 6, trace_scans: 7, response_bytes: 8, new_cap: 9, digests: 0, pending: 0 };
    const got = modelRows({ ...model, counts, bounds, errors: [] }, now, null).slice(6);
    expect(got).toEqual([
      { title: 'Runs dropped', lines: ['3'] },
      { title: 'Run histories trimmed', lines: ['4'] },
      { title: 'Waiting records dropped', lines: ['5'] },
      { title: 'Responses cut', lines: ['8'] },
      { title: 'Reads turned away', lines: ['13'] },
      { title: 'new_cap', lines: ['9'] },
      { title: 'Errors', lines: ['0'] },
    ]);
  });
});

describe('the receiver drawer', () => {
  const t0 = tally([], now);
  const line = (name: string) => {
    const r = receiver(name);
    return receiverLine(r, receiverHealth(r, pool(r.pool), t0));
  };

  it('prints an ended receiver ended once', () => {
    const r = receiver('nomad-2');
    expect(r.ended).toBe(true);
    expect(Object.values(line('nomad-2')).join(' ').match(/ended/g)).toEqual(['ended']);
  });

  it('prints a health label equal to the status once, and the gate once', () => {
    expect(line('openshift-1')).toEqual({ health: '', gate: '', status: 'stale' });
    expect(line('nomad-1')).toEqual({ health: 'not claiming: draining', gate: '', status: 'live' });
    const r = receiver('nomad-1');
    expect(receiverLine(r, receiverHealth(r, pool('nomad'), tally(model.runs, now)))).toEqual({ health: 'failed runs in the last 15 min', gate: 'not claiming: draining', status: 'live' });
  });

  it('counts a receiver in flight when current and open while scrubbing, with the capacity apart', () => {
    expect(capacityText(2, 4, false).join('')).toBe('2 of 4 in flight');
    expect(capacityText(2, 4, true).join('')).toBe('2 open · capacity 4');
    expect(capacityText(2, 4, true)[1]).toBe('4');
  });
});

describe('the key custodian', () => {
  it('reads Updated and Reason from the latest snapshot, with no suspension of its own', () => {
    const c = model.custodians.find((x) => x.pool === 'nomad')!;
    expect(custodianRows(c, now)).toEqual([
      { title: 'Receiver', lines: ['nomad-1'] },
      { title: 'Key ID', lines: [c.key_id] },
      { title: 'Updated', lines: ['3 h ago'] },
      { title: 'Reason', lines: ['rotation'] },
    ]);
  });
});

describe('the header', () => {
  it('says Current, Loading or the moment shown to the second', () => {
    expect(modeText(null, false, true)).toBe('Current');
    expect(modeText(null, false, false)).toBe('Loading');
    expect(modeText(Date.parse('2026-11-24T15:00:00Z'), false, true)).toBe('Paused at 15:00:00 UTC');
    expect(modeText(Date.parse('2026-11-24T15:41:07Z'), true, true)).toBe('Playing at 15:41:07 UTC');
  });
});
