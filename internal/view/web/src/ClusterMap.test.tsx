import { EuiProvider } from '@elastic/eui';
import { readFileSync } from 'node:fs';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import type { View } from './App';
import { ClusterMap } from './ClusterMap';
import { replay, tally } from './model';
import type { Model } from './types';

const model = JSON.parse(readFileSync(new URL('../fixtures/model.json', import.meta.url), 'utf8')) as Model;

const view = (model: Model, t?: number): View => {
  const now = Date.parse(model.now);
  const runs = t === undefined ? model.runs : replay(model.runs, t);
  return {
    model,
    now,
    t: t ?? now,
    scrubbing: t !== undefined,
    runs,
    tally: tally(runs, t ?? now),
    windowStart: Date.parse(model.window_start),
    poolOf: Object.fromEntries(model.pools.map((p) => [p.name, p])),
    receiverOf: Object.fromEntries(model.receivers.map((r) => [r.name, r])),
    custodianOf: Object.fromEntries(model.custodians.map((c) => [c.pool, c])),
    sel: null,
    filters: {},
    hideEnded: false,
    open: () => {},
    openList: () => {},
    close: () => {},
  };
};

const render = (v: View) => renderToStaticMarkup(<EuiProvider globalStyles={false}><ClusterMap view={v} /></EuiProvider>);

const card = (markup: string, name: string) => markup.match(new RegExp('<button[^>]*aria-label="Receiver ' + name + '"[\\s\\S]*?</button>'))?.[0];

const compact = { ...model, hosts: Array.from({ length: 15 }, (_, i) => ({ ...model.hosts[0], name: 'compact-' + i })) };

// Five minutes before the fixture's now, the working, failed and released runs are open on nomad-1.
const before = Date.parse(model.now) - 5 * 60 * 1000;

describe('cluster map receivers', () => {
  it('renders receiver capacity as a determinate progress bar of the runs in flight', () => {
    const c = card(render(view(model)), 'nomad-1');
    const progress = c?.match(/<progress[^>]*>/)?.[0];

    expect(progress).toContain('value="2"');
    expect(progress).toContain('max="3"');
    expect(c).toContain('>in flight<');
    expect(c).toContain('>2/<span>3</span><');
    expect(c).not.toContain('aria-description');
  });

  it('describes compact receiver capacity as in flight', () => {
    expect(render(view(compact))).toContain('title="nomad-1 · failed runs in the last 15 min · 2 of 3 in flight · key custodian"');
  });

  it('counts the open runs while scrubbing, and marks the values that are not replayed as current', () => {
    const markup = render(view(model, before));
    const c = card(markup, 'nomad-1')!;
    expect(c).toMatch(/^<button[^>]*aria-description="current"/);
    expect(c).toContain('>open<');
    expect(c).toContain('>3/<span class="w-current">3</span><');
    expect(c).not.toContain('in flight');
    expect(markup).toContain('4 runs · 3 open');
    expect(markup).toMatch(/aria-description="current">lag 7</);
    expect(markup).toMatch(/aria-description="current">custodian nomad-1 · updated 3 h ago</);
    const small = render(view(compact, before));
    expect(small).toContain('title="nomad-1 · not claiming: draining · 3 open · capacity 3 · key custodian"');
    expect(small).toMatch(/<button[^>]*aria-label="Receiver nomad-1" aria-description="current"/);
  });
});
