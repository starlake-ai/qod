import type { StatementHistoryRowEntry } from '../api/types';

/** The console's line for a distributed run (spec: "distributed: N fragments, mode"), each task's
 * node and duration, and why a run reran on one node. Null for a statement that ran on one node. */
export interface SplitLine {
  summary: string;
  tasks: string[];
  rerun: string | null;
}

const Modes: Record<string, string> = { split_scan: 'split scan' };

type Row = Partial<Pick<StatementHistoryRowEntry, 'runMode' | 'fragments' | 'splitReason' | 'tasks'>>;

export function splitLine(row: Row): SplitLine | null {
  const runMode = row.runMode ?? 'one_node';
  if (runMode === 'one_node') return null;
  const rerun = runMode.endsWith('_rerun');
  const mode = rerun ? runMode.slice(0, -'_rerun'.length) : runMode;
  const tasks = row.tasks ?? [];
  const fragments = row.fragments ?? tasks.filter((t) => t.mode === 'fragment').length;
  return {
    summary: `distributed: ${fragments} fragments, ${Modes[mode] ?? mode}`,
    tasks: tasks.map(
      (t) => `${t.mode} on ${t.node}: ${t.durationMs} ms${t.status === 'ok' ? '' : ` (${t.status})`}`,
    ),
    rerun: rerun ? `reran on one node: ${row.splitReason ?? 'other'}` : null,
  };
}
