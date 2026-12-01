import { bytes, or, stateColor, stateWord } from './format';
import type { Decision, Event, Open, Result, RunDetail } from './types';

export interface Step {
  at: string;
  name: string;
  who: string;
  signer?: string;
  message?: string;
  truncated?: boolean;
  tone: 'ok' | 'bad' | 'key' | 'host';
}

// claimStep is a claim decision: granted or refused by whether it was served, with the claim reason as the wire gives it.
export const claimStep = (d: Decision): Step => ({
  at: d.at,
  name: d.served ? 'claim granted' : 'claim refused',
  who: 'custodian ' + d.custodian + ' · ' + d.reason + (d.previous ? ', before ' + d.previous : ''),
  signer: d.signer,
  tone: 'key',
});

// answerStep is the custodian's answer to a key request: a wrap hands the key over, a refusal gives its reason as the
// wire gives it; null while unanswered.
export function answerStep(o: Open): Step | null {
  if (o.answer === 'wrap') {
    return { at: o.answered_at || o.at, name: 'key handed over', who: or(o.custodian), signer: o.answer_signer, tone: 'key' };
  }
  if (o.answer === 'refusal') {
    return { at: o.answered_at || o.at, name: 'key refused', who: or(o.custodian) + ' · ' + or(o.reason), signer: o.answer_signer, tone: 'bad' };
  }
  return null;
}

// terminalText is a terminal or rejected status: the state, the failure class when it differs from the state's own
// word, and the event when it differs from the class.
export function terminalText(e: Event): string {
  const suffix = e.state.replace(/^TASK_STATE_/, '').toLowerCase();
  const parts = [stateWord(e.state)];
  if (e.class && e.class !== suffix) {
    parts.push(e.class);
  }
  if (e.event && e.event !== e.class) {
    parts.push(e.event);
  }
  return parts.join(' · ');
}

// resultText is the result step: where the outputs went, the ones not returned only when there are some.
export const resultText = (host: string, res: Result): string =>
  'back to ' + host + ' · ' + res.outputs.length + ' inline, ' + res.s3_outputs.length + ' to storage' + (res.not_returned.length ? ', ' + res.not_returned.length + ' not returned' : '');

// outputsText is the Outputs line, its zero parts left out.
export function outputsText(res: Result): string {
  const parts = [
    [res.outputs.length, res.outputs.length + ' inline'],
    [res.s3_outputs.length, res.s3_outputs.length + ' to storage'],
    [res.not_returned.length, res.not_returned.length + ' not returned'],
    [res.reply_size, 'reply ' + bytes(res.reply_size) + (res.reply_cut ? ' (cut)' : '')],
    [res.artifacts, res.artifacts + ' artifacts'],
  ] as const;
  return parts
    .filter(([n]) => n)
    .map(([, text]) => text)
    .join(' · ');
}

// steps is the run's path from its signed facts, grouped by attempt, each step with its signer.
export function steps(detail: RunDetail): { head: string; steps: Step[] }[] {
  const echo = detail.echoes.find((e) => e.joined);
  const host = or(detail.host);
  const groups = detail.attempts.map((a, i) => {
    const s: Step[] = [];
    if (i === 0 && echo) {
      s.push({ at: echo.at, name: 'admitted', who: host + ' → ' + echo.receiver, signer: echo.signer, tone: 'ok' });
    }
    if (a.decision) {
      s.push(claimStep(a.decision));
    }
    for (const o of detail.opens.filter((o) => o.attempt === a.number)) {
      s.push({ at: o.at, name: 'key requested', who: o.receiver, signer: o.signer, tone: 'ok' });
      const answer = answerStep(o);
      if (answer) {
        s.push(answer);
      }
    }
    if (a.start_failure) {
      s.push({ at: a.start_failure.at, name: 'start failed', who: a.receiver + ' · ' + a.start_failure.class + ' · ' + a.start_failure.agent + ' as ' + a.start_failure.profile, signer: a.start_failure.signer, tone: 'bad' });
    }
    let updates = 0;
    for (const e of a.events) {
      const bad = e.state === 'TASK_STATE_FAILED' || e.state === 'TASK_STATE_REJECTED' || e.state === 'TASK_STATE_CANCELED' || !!e.event;
      let who = e.receiver;
      if (e.kind === 'working') {
        who = 'update ' + ++updates;
      } else if (e.kind === 'terminal' || e.kind === 'rejected') {
        who = terminalText(e);
      }
      s.push({ at: e.at, name: e.kind, who, signer: e.signer, message: e.message, truncated: e.truncated, tone: bad ? 'bad' : 'ok' });
    }
    return { head: 'Attempt ' + a.number + ' · ' + a.receiver, steps: s };
  });
  if (!groups.length && echo) {
    groups.push({ head: 'Admitted', steps: [{ at: echo.at, name: 'admitted', who: host + ' → ' + echo.receiver, signer: echo.signer, tone: 'ok' }] });
  }
  const last = groups[groups.length - 1];
  if (last) {
    for (const c of detail.cancels) {
      last.steps.push({ at: c.at, name: 'cancel requested', who: 'host ' + c.host, signer: c.signer, tone: 'host' });
    }
    if (detail.result) {
      const res = detail.result;
      last.steps.push({ at: res.at, name: 'result', who: resultText(host, res), signer: res.signer, tone: stateColor(res.state) === 'danger' ? 'bad' : 'ok' });
    }
  }
  for (const g of groups) {
    g.steps.sort((a, b) => Date.parse(a.at) - Date.parse(b.at));
  }
  return groups;
}
