import type { Forest, SpanNode } from './types';
import type { HealthColor } from './format';

interface Flat {
  span: SpanNode;
  depth: number;
}

export function flatten(forest: Forest): Flat[] {
  const out: Flat[] = [];
  const walk = (span: SpanNode, depth: number) => {
    out.push({ span, depth });
    for (const child of span.children || []) {
      walk(child, depth + 1);
    }
  };
  for (const trace of forest.traces || []) {
    for (const root of trace.roots || []) {
      walk(root, 0);
    }
  }
  return out;
}

interface SpanStatus {
  label: string;
  color: HealthColor;
  error: boolean;
}

// spanStatus reads a span's status as the server encodes it (internal/view/trace.go, allowlist.status): absent is
// unset, a normal span that set no status, shown neutral; "ok" is success; "error: <class>" is a failure with its
// class, "[other]" for one outside the fixed set. Every server span has an end, so none is open.
export function spanStatus(span: SpanNode): SpanStatus {
  const status = span.status || '';
  if (status === '') {
    return { label: 'unset', color: 'subdued', error: false };
  }
  if (status === 'ok') {
    return { label: 'ok', color: 'success', error: false };
  }
  if (status.startsWith('error')) {
    return { label: status, color: 'danger', error: true };
  }
  return { label: status, color: 'subdued', error: false };
}

// noted says whether a marker is shown. A missing parent is not: the top span's parent is usually the caller's own
// span, outside wherry's topics, and the span shows as a root.
export const noted = (m: string | undefined): m is string => !!m && m !== 'missing parent';

// markerText is the sentence a forest's fixed marker code reads as.
export function markerText(marker: string): string {
  switch (marker) {
    case 'oversized record skipped':
      return 'A record over the trace client’s limit was skipped.';
    case 'malformed record skipped':
      return 'A malformed record was skipped.';
    case 'cycle cut':
      return 'A cycle among the spans was cut.';
    case 'no trace topic':
      return 'The tenant has no trace topic.';
    case 'attribute filtered':
      return 'An attribute outside the allowlist was dropped.';
  }
  if (marker.startsWith('truncated: ')) {
    return 'The scan was cut by its ' + marker.slice('truncated: '.length) + ' cap.';
  }
  return '[other]';
}

// The services' colours are the theme's vis tokens, set on the root by App, so high contrast gets its palette.
export const serviceColors: Record<string, string> = { host: 'var(--w-vis-host)', receiver: 'var(--w-vis-receiver)', plugin: 'var(--w-vis-plugin)' };
