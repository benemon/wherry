import { EuiBadge, EuiButton, EuiButtonEmpty, EuiCallOut, EuiDescriptionList, EuiHealth, EuiTab, EuiTabs, EuiText } from '@elastic/eui';
import { useEffect, useState } from 'react';
import type { View } from './App';
import { ApiError, getRun, getTask, getTrace } from './api';
import { Section } from './Drawer';
import { TranscriptPane } from './TranscriptPane';
import { abs, bytes, dur, or, rel, signedBy, stateColor, stateWord } from './format';
import { activeFilters, admittedAt } from './model';
import type { Step } from './path';
import { outputsText, steps } from './path';
import { promptRows } from './prompt';
import { flatten, markerText, noted, serviceColors, spanStatus } from './trace';
import { segments } from './transcript';
import type { Attempt, Forest, RunDetail, RunSummary, Task } from './types';

interface Props {
  view: View;
  id: string;
  fromList: boolean;
  setFromList: (v: boolean) => void;
  wide: boolean;
  setWide: (v: boolean) => void;
}

type Tab = 'overview' | 'transcript' | 'trace' | 'prompt';

// Segments renders agent text as text: its redaction markers muted, search hits marked.
export const Segments = ({ text, q = '' }: { text: string; q?: string }) => (
  <>
    {segments(text, q).map((s, i) =>
      s.kind === 'text' ? <span key={i}>{s.text}</span> : <span key={i} className={s.kind === 'redacted' ? 'w-redacted' : 'w-hit'}>{s.text}</span>,
    )}
  </>
);

// RunDrawer is the run's header, its path and outputs, its live transcript and its trace; the detail is fetched on
// open and again on each model version while the run works, so the status messages follow it.
export function RunDrawer({ view, id, fromList, setFromList, wide, setWide }: Props) {
  const summary: RunSummary | undefined = view.runs.find((r) => r.id === id) || view.model.runs.find((r) => r.id === id);
  const [detail, setDetail] = useState<RunDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [tab, setTab] = useState<Tab | null>(null);
  const working = summary ? !summary.terminal : false;
  useEffect(() => {
    let cancelled = false;
    getRun(id)
      .then((d) => {
        if (!cancelled) {
          setDetail(d);
          setError(null);
        }
      })
      .catch((err: Error) => {
        if (!cancelled) {
          setError(err instanceof ApiError && err.status === 404 ? 'Not found' : err instanceof ApiError && err.status === 507 ? 'Too large to show' : 'Load failed: ' + err.message);
        }
      });
    return () => {
      cancelled = true;
    };
    // The detail is fetched again on each model version only while the run works.
  }, [id, working ? view.model.version : 0]);
  useEffect(() => setTab(null), [id]);

  if (!summary) {
    return <EuiText size="s">Not found</EuiText>;
  }
  const r = summary;
  const t0 = admittedAt(r);
  const shown: Tab = tab ?? (working ? 'transcript' : 'overview');
  const active = activeFilters(view.filters);
  const filterNote = active ? ' (' + active + (active === 1 ? ' filter)' : ' filters)') : '';
  return (
    <>
      {fromList && (
        <div style={{ margin: '-12px 0 -8px -8px' }}>
          <EuiButtonEmpty
            iconType="chevronSingleLeft"
            size="s"
            onClick={() => {
              view.openList(view.filters);
              setFromList(false);
            }}
          >
            Back to runs{filterNote}
          </EuiButtonEmpty>
        </div>
      )}
      <div className="w-section">
        <div className="w-row" style={{ justifyContent: 'space-between', flexWrap: 'nowrap' }}>
          <span className="w-mono" style={{ fontSize: 13, color: 'var(--w-text-heading)', fontWeight: 500 }}>
            {r.id}
          </span>
          <EuiButtonEmpty size="xs" iconType={wide ? 'fullScreenExit' : 'fullScreen'} onClick={() => setWide(!wide)}>
            {wide ? 'Narrow' : 'Widen'}
          </EuiButtonEmpty>
        </div>
        <div className="w-row">
          <EuiBadge color={stateColor(r.state)}>{stateWord(r.state)}</EuiBadge>
          <EuiBadge color="hollow">attempt {detail?.attempt ?? r.attempt}</EuiBadge>
          <EuiBadge color="hollow">{dur((working ? view.t : Date.parse(r.last)) - t0)}</EuiBadge>
          {r.cancelled && <EuiBadge color="default">cancel requested</EuiBadge>}
          {r.storage_unknown && <EuiBadge color="hollow">storage unknown</EuiBadge>}
          {r.truncated?.length ? (
            <EuiBadge color="warning" title={r.truncated.join(', ')}>
              Run history trimmed
            </EuiBadge>
          ) : null}
        </div>
        {r.class && (
          <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8 }}>
            <EuiBadge color="danger">{r.class}</EuiBadge>
            {detail && detail.reason && (
              <div className="w-mono w-reason">
                <Segments text={detail.reason} />
                {reasonCut(detail) && <span className="w-muted"> [cut at 1 KiB]</span>}
              </div>
            )}
            {detail && !detail.reason && <span className="w-muted" style={{ fontSize: 12 }}>no reason recorded</span>}
          </div>
        )}
        <EuiDescriptionList
          compressed
          type="column"
          listItems={[
            { title: 'Agent · model', description: or(r.agent) + ' · ' + or(r.model) },
            { title: 'Tenant · host', description: r.tenant + ' · ' + or(r.host) },
            { title: 'Pool · receiver', description: r.pool + ' · ' + or(r.receiver) },
            { title: 'Admitted', description: <span title={abs(r.admitted || r.first)}>{r.admitted ? rel(view.now, r.admitted) : 'unknown'}</span> },
          ]}
        />
      </div>
      {error && <EuiCallOut title={error} color="warning" size="s" />}
      <EuiTabs size="s">
        <EuiTab isSelected={shown === 'overview'} onClick={() => setTab('overview')}>
          Overview
        </EuiTab>
        <EuiTab isSelected={shown === 'transcript'} onClick={() => setTab('transcript')}>
          {working ? 'Transcript · following' : 'Transcript'}
        </EuiTab>
        <EuiTab isSelected={shown === 'trace'} onClick={() => setTab('trace')}>
          Trace
        </EuiTab>
        <EuiTab isSelected={shown === 'prompt'} onClick={() => setTab('prompt')}>
          Prompt
        </EuiTab>
      </EuiTabs>
      {shown === 'overview' && detail && <Overview view={view} detail={detail} t0={t0} />}
      {shown === 'overview' && !detail && !error && <span className="w-subdued">Loading</span>}
      {shown === 'transcript' && <TranscriptPane view={view} run={r} attempts={detail?.attempts || []} wide={wide} />}
      {shown === 'trace' && <TraceTab run={r} />}
      {shown === 'prompt' && <PromptTab run={r} />}
    </>
  );
}

// reasonCut says whether the reason, the highest attempt's terminal message, was cut at 1 KiB.
const reasonCut = (detail: RunDetail): boolean => {
  const highest = detail.attempts.reduce<Attempt | null>((top, a) => (top && top.number > a.number ? top : a), null);
  return !!highest?.events.some((e) => e.kind === 'terminal' && e.truncated);
};

const toneColor: Record<Step['tone'], string> = { ok: 'var(--w-success)', bad: 'var(--w-danger)', key: 'var(--w-primary)', host: 'var(--w-grey)' };

function Overview({ view, detail, t0 }: { view: View; detail: RunDetail; t0: number }) {
  const groups = steps(detail);
  const res = detail.result;
  const storage = detail.storage;
  const where = storage ? storage.endpoint.replace(/^https?:\/\//, '') + ' / ' + storage.bucket : detail.storage_unknown ? 'unknown' : 'none';
  let firstShown = true;
  return (
    <>
      <Section title="Path">
        {detail.mismatched_echoes ? <span className="w-subdued">{detail.mismatched_echoes} mismatched records</span> : null}
        {groups.map((g) => (
          <div key={g.head}>
            {groups.length > 1 && <div className="w-subdued" style={{ fontWeight: 600, padding: '6px 0 2px' }}>{g.head}</div>}
            {g.steps.map((s, i) => {
              const at = Date.parse(s.at);
              const off = firstShown ? s.at.slice(11, 19) : '+' + dur(Math.max(0, at - t0));
              firstShown = false;
              return (
                <div key={i} className={'w-step' + (at > view.t ? ' w-future' : '')}>
                  <span className="w-subdued" title={abs(s.at)}>
                    {off}
                  </span>
                  <span className="w-dot" style={{ background: toneColor[s.tone] }} />
                  <span className="w-row" style={{ gap: '4px 8px' }}>
                    <span>
                      <b style={{ fontWeight: 500 }}>{s.name}</b> {'· ' + s.who}
                    </span>
                    <EuiBadge color="hollow" iconType="lock">
                      {signedBy(s.signer)}
                    </EuiBadge>
                    {s.message && (
                      <span className="w-mono" style={{ fontSize: 12, flexBasis: '100%', whiteSpace: 'pre-wrap', color: s.tone === 'bad' ? 'var(--w-text-danger)' : undefined }}>
                        <Segments text={s.message} />
                        {s.truncated && <span className="w-muted"> [cut at 1 KiB]</span>}
                      </span>
                    )}
                  </span>
                </div>
              );
            })}
          </div>
        ))}
      </Section>
      <Section title="Outputs">
        <span className="w-subdued">
          {res ? outputsText(res) || 'None' : detail.terminal ? 'No result recorded' : 'No result yet'}
        </span>
        {res && (res.outputs.length > 0 || res.s3_outputs.length > 0 || res.not_returned.length > 0) && (
          <div className="w-list">
            {[...res.outputs.map((o) => ({ ...o, via: 'inline' as const })), ...res.s3_outputs.map((o) => ({ ...o, via: 'storage' as const }))].map((o) => (
              <div key={o.via + o.name + o.sha256} className="w-output">
                <OutputName name={o.name} />
                <EuiBadge color={o.via === 'storage' ? 'primary' : 'default'}>{o.via}</EuiBadge>
                <span className="w-mono w-subdued" style={{ fontSize: 11 }} title={o.sha256}>
                  {bytes(o.size) + ' · sha256 ' + o.sha256.slice(0, 8) + '…' + o.sha256.slice(-8)}
                </span>
              </div>
            ))}
            {res.not_returned.map((n, i) => (
              <div key={'nr' + i} className="w-output w-unreturned">
                <OutputName name={n.name} />
                <EuiBadge color="warning">not returned</EuiBadge>
                <span className="w-subdued">{(n.size ? bytes(n.size) + ' · ' : '') + n.reason}</span>
              </div>
            ))}
          </div>
        )}
        <span className="w-subdued">{'Storage: ' + where}</span>
        {res && (
          <div className="w-row">
            <EuiBadge color="hollow" iconType="lock">
              {'result ' + signedBy(res.signer)}
            </EuiBadge>
            {res.profile && <EuiBadge color="hollow">{'profile ' + res.profile}</EuiBadge>}
          </div>
        )}
      </Section>
    </>
  );
}

// OutputName is a tenant-chosen name, monospace, breaking at each slash; the placeholder for an unsafe one is muted.
const OutputName = ({ name }: { name: string }) =>
  name === '(invalid name)' ? (
    <span className="w-mono w-muted" style={{ fontSize: 13 }}>
      {name}
    </span>
  ) : (
    <span className="w-mono w-name" style={{ fontSize: 13, color: 'var(--w-text-heading)' }}>
      {name.split('/').map((part, i, all) => (
        <span key={i}>
          {part}
          {i < all.length - 1 && (
            <>
              /<wbr />
            </>
          )}
        </span>
      ))}
    </span>
  );

// PromptTab is the task's text and inputs as the host sent them, read when the tab is selected.
function PromptTab({ run }: { run: RunSummary }) {
  const [task, setTask] = useState<Task | null>(null);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => {
    let cancelled = false;
    setTask(null);
    setError(null);
    getTask(run.id)
      .then((t) => !cancelled && setTask(t))
      .catch((err: Error) => !cancelled && setError('Load failed: ' + err.message));
    return () => {
      cancelled = true;
    };
  }, [run.id]);
  if (error) {
    return <EuiCallOut title={error} color="warning" size="s" />;
  }
  if (!task) {
    return <span className="w-subdued">Loading</span>;
  }
  const rows = promptRows(task);
  if (rows.state) {
    return <span className="w-subdued">{rows.state}</span>;
  }
  const none = <span className="w-muted">none</span>;
  return (
    <div className="w-section">
      {rows.text === null ? (
        none
      ) : (
        <div className="w-transcript w-prompt">
          <bdi className="w-text">{rows.text}</bdi>
        </div>
      )}
      <EuiDescriptionList
        compressed
        type="column"
        listItems={[
          { title: 'Size', description: rows.size },
          {
            title: 'Files',
            description: rows.files.length ? (
              <div style={{ display: 'flex', flexDirection: 'column' }}>
                {rows.files.map((f, i) => (
                  <span key={i} className="w-mono" style={{ fontSize: 12 }}>
                    {f}
                  </span>
                ))}
              </div>
            ) : (
              none
            ),
          },
        ]}
      />
    </div>
  );
}

function TraceTab({ run }: { run: RunSummary }) {
  const [forest, setForest] = useState<Forest | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [picked, setPicked] = useState<string | null>(null);
  useEffect(() => {
    setForest(null);
    setError(null);
    setPicked(null);
  }, [run.id]);
  const load = () => {
    setLoading(true);
    getTrace(run.id)
      .then((f) => {
        setForest(f);
        setError(null);
      })
      .catch((err: Error) => setError(err instanceof ApiError && err.status === 503 ? 'Busy, try again' : 'Load failed: ' + err.message))
      .finally(() => setLoading(false));
  };
  if (!forest) {
    return (
      <div className="w-section" style={{ alignItems: 'flex-start' }}>
        <EuiButton size="s" iconType="inspect" onClick={load} isLoading={loading}>
          Load trace
        </EuiButton>
        {error && <EuiCallOut title={error} color="warning" size="s" />}
      </div>
    );
  }
  const flat = flatten(forest);
  if (!flat.length) {
    return (
      <EuiCallOut title="No spans for this run" color="primary" iconType="info" size="s">
        <p>{forest.read.records + ' records read'}</p>
        {forest.markers.some(noted) && <p>{forest.markers.filter(noted).map(markerText).join(' · ')}</p>}
      </EuiCallOut>
    );
  }
  const s0 = Math.min(...flat.map((f) => Date.parse(f.span.start)));
  const sEnd = Math.max(...flat.map((f) => Date.parse(f.span.end)));
  const total = Math.max(1, sEnd - s0);
  const pickedId = picked ?? (flat.find((f) => spanStatus(f.span).error) || flat[0]).span.id;
  const sel = flat.find((f) => f.span.id === pickedId)?.span;
  return (
    <div className="w-section">
      <div className="w-row w-subdued" style={{ gap: 12 }}>
        {Object.keys(serviceColors).map((k) => (
          <span key={k} className="w-row" style={{ gap: 6 }}>
            <span className="w-swatch" style={{ background: serviceColors[k] }} />
            {k}
          </span>
        ))}
        <span className="w-row" style={{ gap: 6 }}>
          <span className="w-swatch" style={{ background: 'var(--w-danger)' }} />
          error
        </span>
        <span style={{ marginLeft: 'auto' }}>{flat.length + ' spans · ' + dur(total)}</span>
      </div>
      <div className="w-waterfall-head">
        <span>Span</span>
        <span style={{ display: 'flex', justifyContent: 'space-between' }}>
          <span>0</span>
          <span>{dur(total / 2)}</span>
          <span>{dur(total)}</span>
        </span>
        <span style={{ textAlign: 'right' }}>Duration</span>
      </div>
      <div style={{ display: 'flex', flexDirection: 'column' }}>
        {flat.map(({ span, depth }) => {
          const a = Date.parse(span.start) - s0;
          const b = Date.parse(span.end) - s0;
          const status = spanStatus(span);
          return (
            <button key={span.id} type="button" className={'w-span' + (span.id === pickedId ? ' w-selected' : '')} onClick={() => setPicked(span.id)} aria-label={span.name + ', ' + or(span.service) + ', ' + dur(span.duration_ms)}>
              <span className="w-spanname" style={{ paddingLeft: depth * 12 }}>
                {span.name}
              </span>
              <span className="w-track">
                <span className="w-bar" style={{ left: ((100 * a) / total).toFixed(2) + '%', width: 'max(3px, ' + ((100 * (b - a)) / total).toFixed(2) + '%)', background: status.error ? 'var(--w-danger)' : serviceColors[span.service || ''] || 'var(--w-grey)' }} />
              </span>
              <span style={{ textAlign: 'right', fontSize: 12, color: status.error ? 'var(--w-text-danger)' : 'var(--w-text-subdued)' }}>{dur(span.duration_ms)}</span>
            </button>
          );
        })}
      </div>
      {sel && (
        <div style={{ border: '1px solid var(--w-border-subdued)', borderRadius: 8, padding: 12 }} className="w-section">
          <div className="w-row" style={{ justifyContent: 'space-between' }}>
            <span className="w-mono" style={{ fontSize: 13, fontWeight: 500, color: 'var(--w-text-heading)' }}>
              {sel.name}
            </span>
            {spanStatus(sel).label && (
              <EuiHealth color={spanStatus(sel).color} textSize="xs">
                {spanStatus(sel).label}
              </EuiHealth>
            )}
          </div>
          <EuiDescriptionList
            compressed
            type="column"
            listItems={[
              { title: 'Service', description: or(sel.service) },
              { title: 'Start', description: <span title={abs(sel.start)}>{'+' + dur(Date.parse(sel.start) - s0)}</span> },
              { title: 'Duration', description: dur(sel.duration_ms) },
              { title: 'Events', description: String(sel.events || 0) },
              ...(noted(sel.marker) ? [{ title: 'Note', description: markerText(sel.marker) }] : []),
            ]}
          />
          {Object.keys(sel.attributes || {}).length > 0 && (
            <div className="w-list">
              {Object.keys(sel.attributes)
                .sort()
                .map((k) => (
                  <div key={k} className="w-attrs">
                    <span className="w-mono w-subdued">{k}</span>
                    <span className="w-mono">{sel.attributes[k]}</span>
                  </div>
                ))}
            </div>
          )}
        </div>
      )}
      {forest.markers.some(noted) && <EuiCallOut title={forest.markers.filter(noted).map(markerText).join(' · ')} color="primary" iconType="info" size="s" />}
      {!forest.complete && (
        <EuiButtonEmpty size="s" iconType="plus" onClick={load} isLoading={loading}>
          Load more
        </EuiButtonEmpty>
      )}
      <span className="w-subdued">{forest.read.records + ' records read'}</span>
      {error && <EuiCallOut title={error} color="warning" size="s" />}
    </div>
  );
}
