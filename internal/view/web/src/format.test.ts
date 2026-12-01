import { describe, expect, it } from 'vitest';
import { stateWord } from './format';

describe('stateWord', () => {
  it('lower-cases each A2A task state and passes any other value through', () => {
    const states = ['UNSPECIFIED', 'SUBMITTED', 'WORKING', 'COMPLETED', 'FAILED', 'CANCELED', 'INPUT_REQUIRED', 'REJECTED', 'AUTH_REQUIRED'];
    for (const s of states) {
      expect(stateWord('TASK_STATE_' + s)).toBe('task_state_' + s.toLowerCase());
    }
    expect(stateWord('TASK_STATE_WORKING')).toBe('task_state_working');
    expect(stateWord('[other]')).toBe('[other]');
    expect(stateWord('TASK_STATE_NEW')).toBe('TASK_STATE_NEW');
  });
});
