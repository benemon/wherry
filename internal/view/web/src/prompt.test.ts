import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { promptRows } from './prompt';
import type { Task } from './types';

const task = JSON.parse(readFileSync(new URL('../fixtures/task.json', import.meta.url), 'utf8')) as Task;

describe('prompt rows', () => {
  it('shows the text, the size with the part shown when cut and a line per input', () => {
    expect(promptRows(task)).toEqual({
      state: null,
      text: 'Fix the failing integration tests on this branch.\nRun make integration before you finish.',
      size: '40.0 KiB, 89 B shown',
      files: ['notes/plan.md 2.1 KiB', 'config.json 312 B', 'fixtures/dump.sql 45.8 MiB'],
    });
  });

  it('counts the part shown in UTF-8 bytes', () => {
    expect(promptRows({ ...task, text: 'é'.repeat(8192), size: 40960 }).size).toBe('40.0 KiB, 16.0 KiB shown');
  });

  it('gives none for no text parts and no inputs, and no shown part when whole', () => {
    expect(promptRows({ state: 'ok', text: '', size: 0, truncated: false, files: [] })).toEqual({ state: null, text: null, size: '0 B', files: [] });
  });

  it('shows a task not read as its state, an invalid one as not retained', () => {
    const empty = { text: '', size: 0, truncated: false, files: [] };
    expect(promptRows({ ...empty, state: 'not_claimed' }).state).toBe('Not claimed');
    expect(promptRows({ ...empty, state: 'not_retained' }).state).toBe('Not retained');
    expect(promptRows({ ...empty, state: 'invalid' })).toEqual({ state: 'Not retained', text: null, size: '', files: [] });
  });
});
