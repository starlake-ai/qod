import type { StatementHistoryRowEntry } from '../api/types';

/** The console's line for a distributed run ("distributed: N stages, engine"), each task's node and
 * duration, and why a run reran on one node. Null for a statement that ran on one node. History
 * keeps a run's stage count under its `fragments` field, and none for a principal holding column or
 * row policies, whose line then names the mode alone. */
export interface SplitLine {
  summary: string;
  tasks: string[];
  rerun: string | null;
}

type Row = Partial<Pick<StatementHistoryRowEntry, 'runMode' | 'fragments' | 'splitReason' | 'tasks'>>;

export function splitLine(row: Row): SplitLine | null {
  const runMode = row.runMode ?? 'one_node';
  if (runMode === 'one_node') return null;
  const rerun = runMode.endsWith('_rerun');
  const mode = rerun ? runMode.slice(0, -'_rerun'.length) : runMode;
  const tasks = row.tasks ?? [];
  const stages = row.fragments;
  return {
    summary:
      stages == null
        ? `distributed: ${mode}`
        : `distributed: ${stages} ${stages === 1 ? 'stage' : 'stages'}, ${mode}`,
    tasks: tasks.map(
      (t) => `${t.mode} on ${t.node}: ${t.durationMs} ms${t.status === 'ok' ? '' : ` (${t.status})`}`,
    ),
    rerun: rerun ? `reran on one node: ${row.splitReason ?? 'other'}` : null,
  };
}
