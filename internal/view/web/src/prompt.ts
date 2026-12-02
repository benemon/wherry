import { bytes } from './format';
import type { Task } from './types';

export interface PromptRows {
  state: string | null;
  text: string | null;
  size: string;
  files: string[];
}

const notShown: Record<string, string> = { not_claimed: 'Not claimed', not_retained: 'Not retained', invalid: 'Invalid' };

// promptRows is the Prompt tab's rows: a task not shown is its state alone; a shown one is its text, null for none,
// its size with the part shown when cut, and one line per input.
export function promptRows(task: Task): PromptRows {
  if (task.state !== 'ok') {
    return { state: notShown[task.state], text: null, size: '', files: [] };
  }
  const shown = new TextEncoder().encode(task.text).length;
  return {
    state: null,
    text: task.text || null,
    size: bytes(task.size) + (task.truncated ? ', ' + bytes(shown) + ' shown' : ''),
    files: task.files.map((f) => f.name + ' ' + bytes(f.size)),
  };
}
