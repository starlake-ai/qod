import { fileName, isRunning, type ExportPage } from '../api/exports';
import type { ExportJob } from '../api/types';
import { fmtBytes } from '../format';
import { ExportStatus } from './ExportsSection';

export interface ExportFileBodyProps extends ExportPage {
  /** Whether a download starts, for its button to be off meanwhile. */
  busy: boolean;
  username: string;
  tenant: string | null;
  onRead: () => void;
  onDownload: (j: ExportJob) => void;
  onSignOut: () => void;
}

/** The page an export's link leads to when it needs a sign-in, without state (the tests render it).
  * An administrator reads every export of the tenant. Whether this one is theirs only the manager
  * knows, as an identity provider can sign them in under another name than their user's: the page
  * says whose it is and lets them try. */
export function ExportFileBody(p: ExportFileBodyProps) {
  const { job } = p;
  const mine = job !== null && job.user === p.username && job.tenant === p.tenant;
  return (
    <div className="card">
      <div className="card-title">Exported file</div>
      {p.notYours && <p>This export belongs to another user, or it ended more than 30 days ago.</p>}
      {job && job.status === 'succeeded' && (
        <>
          <p style={{ overflowWrap: 'anywhere' }}><code>{fileName(job)}</code> ({fmtBytes(job.bytes)})</p>
          {!mine && <p>{job.user} ran this export, and only they can download its file.</p>}
          <p>
            <button type="button" disabled={p.busy} onClick={() => p.onDownload(job)}>
              {p.busy ? 'Downloading...' : 'Download'}
            </button>
          </p>
        </>
      )}
      {job && job.status !== 'succeeded' && (
        <>
          <ExportStatus job={job} whole={job} who={mine ? 'mine' : 'tenant'} />
          <p>Only an export that succeeded has a file to download.</p>
        </>
      )}
      {p.error && <div className="login-err">Error: {p.error}</div>}
      {job === null && !p.notYours && !p.error && <div className="loading">Loading...</div>}
      {(job ? isRunning(job) : p.error !== null) && (
        <button type="button" className="secondary" onClick={p.onRead}>{job ? 'Look again' : 'Try again'}</button>
      )}
      {(p.notYours || (job !== null && !mine)) && (
        <p className="subtle">
          You are signed in as {p.username}{p.tenant && ` of tenant ${p.tenant}`}.{' '}
          <button type="button" className="secondary" onClick={p.onSignOut}>Sign in as someone else</button>
        </p>
      )}
    </div>
  );
}
