import { describe, expect, it } from 'vitest';
import { splitLine } from './splitLine';

const base = { runMode: 'one_node', fragments: null, splitReason: null, tasks: [] };

describe('splitLine', () => {
  it('says nothing of a statement that ran on one node', () => {
    expect(splitLine(base)).toBeNull();
    expect(splitLine({})).toBeNull();
  });

  it('names the stages, the mode and each task with its node and duration', () => {
    expect(
      splitLine({
        runMode: 'engine',
        fragments: 2,
        tasks: [
          { node: 'n1', mode: 'stage', durationMs: 120, status: 'ok' },
          { node: 'n2', mode: 'stage', durationMs: 140, status: 'ok' },
          { node: 'n1', mode: 'final', durationMs: 15, status: 'ok' },
        ],
      }),
    ).toEqual({
      summary: 'distributed: 2 stages, engine',
      tasks: ['stage on n1: 120 ms', 'stage on n2: 140 ms', 'final on n1: 15 ms'],
      rerun: null,
    });
  });

  it('says why a run reran on one node, and how each task ended', () => {
    expect(
      splitLine({
        runMode: 'engine_rerun',
        fragments: 3,
        splitReason: 'task_refused',
        tasks: [
          { node: 'n1', mode: 'stage', durationMs: 30, status: 'refused' },
          { node: 'n2', mode: 'stage', durationMs: 12, status: 'cancelled' },
        ],
      }),
    ).toEqual({
      summary: 'distributed: 3 stages, engine',
      tasks: ['stage on n1: 30 ms (refused)', 'stage on n2: 12 ms (cancelled)'],
      rerun: 'reran on one node: task_refused',
    });
  });

  it('says one stage in the singular, and only the mode when history keeps no stage count', () => {
    expect(splitLine({ runMode: 'engine', fragments: 1, tasks: [] })?.summary).toBe(
      'distributed: 1 stage, engine',
    );
    expect(splitLine({ runMode: 'engine', fragments: null, tasks: [] })?.summary).toBe(
      'distributed: engine',
    );
    expect(splitLine({ runMode: 'engine', tasks: [] })?.summary).toBe('distributed: engine');
  });
});
