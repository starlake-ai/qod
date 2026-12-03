import { describe, expect, it } from 'vitest';
import { splitLine } from './splitLine';

const base = { runMode: 'one_node', fragments: null, splitReason: null, tasks: [] };

describe('splitLine', () => {
  it('says nothing of a statement that ran on one node', () => {
    expect(splitLine(base)).toBeNull();
    expect(splitLine({})).toBeNull();
  });

  it('names the fragments, the mode and each task with its node and duration', () => {
    expect(
      splitLine({
        runMode: 'split_scan',
        fragments: 2,
        tasks: [
          { node: 'n1', mode: 'fragment', durationMs: 120, status: 'ok' },
          { node: 'n2', mode: 'fragment', durationMs: 140, status: 'ok' },
          { node: 'n1', mode: 'combine', durationMs: 15, status: 'ok' },
        ],
      }),
    ).toEqual({
      summary: 'distributed: 2 fragments, split scan',
      tasks: ['fragment on n1: 120 ms', 'fragment on n2: 140 ms', 'combine on n1: 15 ms'],
      rerun: null,
    });
  });

  it('says why a run reran on one node, and how each task ended', () => {
    expect(
      splitLine({
        runMode: 'split_scan_rerun',
        fragments: 2,
        splitReason: 'task_failed',
        tasks: [
          { node: 'n1', mode: 'fragment', durationMs: 30, status: 'failed' },
          { node: 'n2', mode: 'fragment', durationMs: 12, status: 'cancelled' },
        ],
      }),
    ).toEqual({
      summary: 'distributed: 2 fragments, split scan',
      tasks: ['fragment on n1: 30 ms (failed)', 'fragment on n2: 12 ms (cancelled)'],
      rerun: 'reran on one node: task_failed',
    });
  });
});
