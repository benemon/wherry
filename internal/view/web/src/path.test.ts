import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { answerStep, claimStep, outputsText, steps, terminalText } from './path';
import type { Event, RunDetail } from './types';

const read = <T>(name: string): T => JSON.parse(readFileSync(new URL('../fixtures/' + name, import.meta.url), 'utf8')) as T;

const failed = read<RunDetail>('run-failed.json');
const working = read<RunDetail>('run-working.json');

const all = (d: RunDetail) => steps(d).flatMap((g) => g.steps.map((s) => s.name + ' · ' + s.who));

describe('the run path', () => {
  it('shows a refused key request as refused, with its reason as the wire gives it', () => {
    const refusal = failed.opens.find((o) => o.answer === 'refusal')!;
    expect(answerStep(refusal)).toMatchObject({ name: 'key refused', who: 'nomad-1 · pool suspended', tone: 'bad' });
    expect(all(failed)).toContain('key refused · nomad-1 · pool suspended');
    const wrap = failed.opens.find((o) => o.answer === 'wrap')!;
    expect(answerStep(wrap)).toMatchObject({ name: 'key handed over', who: 'nomad-1', tone: 'key' });
    expect(answerStep({ ...wrap, answer: undefined })).toBeNull();
  });

  it('names the claim step by whether it was served, with the claim reason as the wire gives it', () => {
    const d = failed.attempts[0].decision!;
    expect(claimStep(d)).toMatchObject({ name: 'claim granted', who: 'custodian nomad-1 · unchanged' });
    expect(claimStep({ ...d, reason: 'lease', previous: 'nomad-2' }).who).toBe('custodian nomad-1 · lease, before nomad-2');
    expect(claimStep({ ...d, reason: 'live', served: false }).name).toBe('claim refused');
    for (const reason of ['unchanged', 'released', 'lease', 'live']) {
      expect(claimStep({ ...d, reason }).who).toBe('custodian nomad-1 · ' + reason);
    }
  });

  it('prints the failure class only when it differs from the state, and the event only when it differs from the class', () => {
    const e = (state: string, cls?: string, event?: string): Event => ({ ...failed.attempts[1].events[3], state, class: cls, event });
    expect(terminalText(e('TASK_STATE_FAILED', 'failed'))).toBe('task_state_failed');
    expect(terminalText(e('TASK_STATE_FAILED', 'key-lost', 'key-lost'))).toBe('task_state_failed · key-lost');
    expect(terminalText(e('TASK_STATE_CANCELED', 'canceled'))).toBe('task_state_canceled');
    expect(terminalText(e('TASK_STATE_REJECTED', 'rejected'))).toBe('task_state_rejected');
    expect(all(failed)).toContain('terminal · task_state_failed');
    expect(all(failed).join('\n')).not.toMatch(/task_state_failed · failed/);
  });

  it('gives the status kinds, the cancel and the result as their names', () => {
    expect(all(failed)).toEqual(expect.arrayContaining(['admitted · laptop-1 → nomad-1', 'claimed · nomad-1', 'cancel requested · host laptop-1', 'result · back to laptop-1 · 1 inline, 1 to storage, 2 not returned']));
    expect(all(working)).toContain('working · update 1');
  });

  it('leaves the zero parts out of the outputs line', () => {
    expect(outputsText(failed.result!)).toBe('1 inline · 1 to storage · 2 not returned · 2 artifacts');
    expect(outputsText({ ...failed.result!, outputs: [], s3_outputs: [], not_returned: [], artifacts: 0, reply_size: 3072, reply_cut: true })).toBe('reply 3.0 KiB (cut)');
  });
});
