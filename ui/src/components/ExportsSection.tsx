import { Fragment, useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../api/client';
import {
  NOTHING_SAID, nextToRead, readLabel, saidAfterFailure, saidAfterList, saidAtStart, type Said,
} from '../api/exportList';
import { pollExports, type ExportPoll } from '../api/exportPolling';
import {
  EXPORT_LIST_LIMIT, downloadExport, exportAgain, fileMayBeThere, isRunning, oneCall, statusWords, wholeExport,
} from '../api/exports';
import type { ExportJob } from '../api/types';
import { fmtBytes } from '../format';
import { shortTs } from './StatementTable';

/** Whose exports are listed: the caller's own, with their actions, or every one of a tenant, which
  * its admins read. */
type Who = 'mine' | 'tenant';

const BADGE: Record<string, string> = { running: '', succeeded: 'good', failed: 'bad', cancelled: 'warn', killed: 'warn' };

function formatWords(j: ExportJob): string {
  return j.format === 'csv' ? 'CSV' : j.format === 'parquet' ? 'Parquet' : j.format;
}

/** The status, and under it why the export did not succeed and whether its file may be there. */
export function ExportStatus({ job, whole, who }: { job: ExportJob; whole: ExportJob | null; who: Who }) {
  return (
    <>
      <span className={`badge ${BADGE[job.status] ?? ''}`}>{statusWords(job.status)}</span>
      {job.errorCode && (
        <div className="subtle" style={{ marginTop: 4, overflowWrap: 'anywhere' }}>
          <code>{job.errorCode}</code>: {whole ? whole.error ?? 'no reason was recorded' : 'Details has the reason.'}
        </div>
      )}
      {fileMayBeThere(job) && (
        <div style={{ marginTop: 4, overflowWrap: 'anywhere' }}>
          The file may be at <code>{job.location}</code>: check there before {who === 'mine' ? 'you run it again' : 'it is run again'}.
        </div>
      )}
    </>
  );
}

function ExportDetails({ job, whole, busy, onRead }: {
  job: ExportJob; whole: ExportJob | null; busy: string | null; onRead: (j: ExportJob) => void;
}) {
  const facts: [string, string][] = [
    ['Id', job.id],
    ['Database', job.database],
    ['Pool', job.pool],
    ['Format', job.format === 'csv' && job.spreadsheet ? 'CSV for a spreadsheet' : formatWords(job)],
    ['Location', job.location],
    ...(job.finishedAt ? [['Ended', shortTs(job.finishedAt)] as [string, string]] : []),
    ...(job.tries > 1 ? [['Tries', String(job.tries)] as [string, string]] : []),
  ];
  return (
    <>
      {facts.map(([name, value]) => (
        <div key={name} style={{ overflowWrap: 'anywhere' }}><span className="subtle">{name}</span> <code>{value}</code></div>
      ))}
      <pre style={{ maxHeight: '20rem', overflow: 'auto', whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>
        {whole ? whole.sql : `${job.sql}...`}
      </pre>
      {!whole && (
        <button type="button" className="secondary" disabled={busy !== null} onClick={() => onRead(job)}>
          {busy === `read:${job.id}` ? 'Reading...' : readLabel(job)}
        </button>
      )}
    </>
  );
}

export interface ExportsBodyProps {
  rows: ExportJob[] | null;
  enabled: boolean;
  who: Who;
  /** Why the last read of the list failed; the rows are then those of the read before. */
  readError: string | null;
  /** The call that runs (`cancel:<id>`), if any: the buttons are off meanwhile. */
  busy: string | null;
  /** The exports whose details are open. */
  open: ReadonlySet<string>;
  /** The exports read on their own, by id. */
  read: Record<string, ExportJob>;
  onDownload: (j: ExportJob) => void;
  onCancel: (j: ExportJob) => void;
  onRunAgain: (j: ExportJob) => void;
  onToggle: (j: ExportJob) => void;
  onRead: (j: ExportJob) => void;
}

/** The list, without state (the tests render it). Statements, errors, names and locations are what
  * users typed: they are shown as text, and nothing links to them. */
export function ExportsBody(p: ExportsBodyProps) {
  const { rows, who, busy } = p;
  const mine = who === 'mine';
  const action = (name: string, j: ExportJob, label: string, running: string, cls: string | undefined, run: (j: ExportJob) => void) => (
    <button type="button" className={cls} disabled={busy !== null} onClick={() => run(j)}>
      {busy === `${name}:${j.id}` ? running : label}
    </button>
  );
  return (
    <>
      {!p.enabled && (
        <p className="subtle">Exports are off on this manager (<code>QOD_EXPORT_ENABLED</code>): none can be started.</p>
      )}
      {p.readError && <div className="login-err">Error: {p.readError}</div>}
      {rows === null
        ? (!p.readError && <div className="loading">Loading...</div>)
        : rows.length === 0
          ? <p className="subtle">{mine ? 'You have no export.' : 'No export in this tenant.'}</p>
          : (
            <div style={{ overflowX: 'auto' }}>
              <table>
                <thead>
                  <tr>
                    <th>Started</th>
                    {!mine && <th>User</th>}
                    <th>Destination</th>
                    <th style={{ width: '35%', minWidth: '15rem' }}>Status</th>
                    <th style={{ textAlign: 'right' }}>Rows</th>
                    <th style={{ textAlign: 'right' }}>Size</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {rows.map(j => {
                    const whole = wholeExport(j, p.read[j.id]);
                    const open = p.open.has(j.id);
                    return (
                      <Fragment key={j.id}>
                        <tr title={j.sql}>
                          <td className="subtle">{shortTs(j.createdAt)}</td>
                          {!mine && <td>{j.user}</td>}
                          <td>{j.destination} ({formatWords(j)})</td>
                          <td><ExportStatus job={j} whole={whole} who={who} /></td>
                          <td style={{ textAlign: 'right' }}>{j.rows?.toLocaleString() ?? '-'}</td>
                          <td style={{ textAlign: 'right', whiteSpace: 'nowrap' }}>{fmtBytes(j.bytes)}</td>
                          <td>
                            <div className="cred-actions">
                              <button type="button" className="secondary" aria-expanded={open} onClick={() => p.onToggle(j)}>Details</button>
                              {mine && isRunning(j) && action('cancel', j, 'Cancel', 'Cancelling...', 'danger', p.onCancel)}
                              {mine && j.status === 'succeeded' && action('download', j, 'Download', 'Downloading...', undefined, p.onDownload)}
                              {mine && !isRunning(j) && p.enabled && action('again', j, 'Run again', 'Starting...', 'secondary', p.onRunAgain)}
                            </div>
                          </td>
                        </tr>
                        {open && (
                          <tr>
                            <td colSpan={mine ? 6 : 7}><ExportDetails job={j} whole={whole} busy={busy} onRead={p.onRead} /></td>
                          </tr>
                        )}
                      </Fragment>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
      {rows !== null && rows.length >= EXPORT_LIST_LIMIT && (
        <p className="subtle">Only the latest {EXPORT_LIST_LIMIT} are listed.</p>
      )}
    </>
  );
}

/** What the page says of its calls, without state (the tests render it). */
export function CallsSaid({ said }: { said: Said }) {
  return (
    <>
      {said.failed && <div className="login-err">Error: {said.failed}</div>}
      {said.unread && <div className="login-err">The statement could not be read: {said.unread}</div>}
      {said.notice && <div className="subtle" role="status">{said.notice.text}</div>}
    </>
  );
}

/** Query exports: the caller's own (Profile > Exports), or with `tenant` every one of that tenant,
  * for its admins (Tenant > Export destinations). A list with a running export is read again every
  * 3 s. */
export function ExportsSection({ tenant }: { tenant?: string }) {
  const [rows, setRows] = useState<ExportJob[] | null>(null);
  const [enabled, setEnabled] = useState(true);
  const [readError, setReadError] = useState<string | null>(null);
  // Apart from the list's own error: its next read, 3 s later, must not take away why an action failed.
  const [said, setSaid] = useState<Said>(NOTHING_SAID);
  const [busy, setBusy] = useState<string | null>(null);
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  const [read, setRead] = useState<Record<string, ExportJob>>({});
  const poll = useRef<ExportPoll | null>(null);
  const run = useRef(oneCall(setBusy));
  // The status each export had when it was last read on its own.
  const asked = useRef<Record<string, string>>({});

  useEffect(() => {
    const p = pollExports({
      read: () => api.listExports(EXPORT_LIST_LIMIT, tenant),
      onRead: r => {
        setRows(r.exports);
        setEnabled(r.enabled);
        setReadError(null);
        setSaid(s => saidAfterList(s, r.exports));
      },
      onError: e => setReadError(errorMessage(e)),
      hidden: () => document.visibilityState === 'hidden',
      setTimer: (fn, ms) => window.setTimeout(fn, ms),
      clearTimer: h => window.clearTimeout(h as number),
    });
    poll.current = p;
    void p.refresh();
    const onVisible = () => { if (document.visibilityState === 'visible') p.shown(); };
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      document.removeEventListener('visibilitychange', onVisible);
      p.stop();
    };
  }, [tenant]);

  /** One action on `j`. The list is read again after it, failed or not: a refusal can mean that what
    * is shown is out of date, and what lost its answer may be done. A download changes nothing. */
  function act(name: string, j: ExportJob, call: () => Promise<void>, done?: string) {
    const id = `${name}:${j.id}`;
    void run.current(id, async () => {
      setSaid(s => saidAtStart(s, id));
      try {
        await call();
        if (name === 'download') return;
        if (done) setSaid(s => ({ ...s, notice: { of: id, text: done } }));
      } catch (e) {
        const why = errorMessage(e);
        setSaid(s => saidAfterFailure(s, id, why));
      }
      await poll.current?.refresh();
    });
  }

  function readWhole(j: ExportJob) {
    act('read', j, async () => {
      asked.current[j.id] = j.status;
      const { job } = await api.getExport(j.id);
      setRead(r => ({ ...r, [job.id]: job }));
    });
  }

  // Another call may run, such as the cancel that ended the export: the read then goes right after it.
  useEffect(() => {
    const next = busy === null && rows !== null ? nextToRead(rows, open, read, asked.current) : undefined;
    if (next) readWhole(next);
  }, [rows, open, read, busy]);

  function toggle(j: ExportJob) {
    // Opened anew, it is read again if its last read failed.
    if (!open.has(j.id)) delete asked.current[j.id];
    setOpen(ids => {
      const next = new Set(ids);
      if (!next.delete(j.id)) next.add(j.id);
      return next;
    });
  }

  return (
    <div className="card">
      <div className="card-title">{tenant === undefined ? 'Exports' : "This tenant's exports"}</div>
      <p className="subtle">
        {tenant === undefined
          ? <>
              An export runs one SELECT as you, with your grants, masks and row policies, and writes its whole result as
              one file to a destination your tenant's admins set up. Start one with <code>qod export start</code>, or
              from a chat client with <code>export_query</code>. An export stays listed for 30 days.
            </>
          : <>
              Every user's exports of the last 30 days. Only the user who started an export downloads its file, cancels
              it or runs it again, on their Profile page.
            </>}
      </p>
      <CallsSaid said={said} />
      <ExportsBody
        rows={rows} enabled={enabled} who={tenant === undefined ? 'mine' : 'tenant'} readError={readError}
        busy={busy} open={open} read={read}
        onDownload={j => act('download', j, () => downloadExport(j, api, url => window.location.assign(url)))}
        onCancel={j => act('cancel', j, async () => { await api.cancelExport(j.id); },
          'Cancel asked. The export may still run for a few seconds: one cancelled in time publishes nothing, ' +
          'one already completing ends succeeded, with its file.')}
        onRunAgain={j => act('again', j, () => exportAgain(j.id, api), 'Export started.')}
        onToggle={toggle} onRead={readWhole}
      />
    </div>
  );
}
