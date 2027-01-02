import { useCallback, useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../api/client';
import {
  EMPTY_DESTINATION_FORM, addDestinationRequest, destinationForm, destinationReady, destinationUpdate,
  editAfterFailedSave, lacksLinkLife, leavesFiles, linksOf, movesKeys, oneCall, probesKeys, removalWarning, writeError,
  type DestinationEdit, type DestinationForm,
} from '../api/exports';
import { describeEndpoint } from '../api/s3Credentials';
import type { ExportDestination } from '../api/types';
import { fmtBytes } from '../format';
import { DeleteIcon } from './Icons';
import { Modal } from './Modal';

const LOST = 'The change may have been made: look at the list before you try again.';

/** What a field is called in a sentence. */
const FIELD_NAMES: Record<keyof DestinationForm, string> = {
  name: 'name', location: 'folder', accessKeyId: 'access key id', secretAccessKey: 'secret access key',
  region: 'region', endpoint: 'endpoint', urlStyle: 'URL style', maxBytes: 'largest file',
  links: 'download links', linkSeconds: 'life of a download link',
};

/** The download links of `d`, as the list says them. */
function linksWords(d: ExportDestination): string {
  const links = linksOf(d);
  return links === 'none' ? 'no links' : links === 'owner' ? 'who ran the export, signed in' : `${d.linkSeconds} s`;
}

/** Said of both kinds of links, as the store sends the file to the browser with either. */
const UNREACHABLE = "Choose none when your users' browsers cannot reach the endpoint.";

/** What each choice of the form means. */
function linksHelp(links: string): string {
  if (links === 'none') return 'Users read their files in the bucket, with tools and keys of their own.';
  if (links === 'owner') {
    return 'A link opens in the console, for 30 days after the export ended. The manager must know its public ' +
      'address (QOD_PUBLIC_BASE_URL). A script that fetches the URL of qod export link stops working: move it to ' +
      `qod export download first. The file itself still comes from the endpoint. ${UNREACHABLE}`;
  }
  return `Anyone holding a link downloads the file until it expires. ${UNREACHABLE}`;
}

/** The destinations, without state (the tests render it). */
export function DestinationsTable({ rows, busy, onEdit, onRemove }: {
  rows: ExportDestination[];
  busy: boolean;
  onEdit: (d: ExportDestination) => void;
  onRemove: (d: ExportDestination) => void;
}) {
  if (rows.length === 0) {
    return <p className="subtle">No destination yet: this tenant's users cannot export.</p>;
  }
  return (
    <>
      <div style={{ overflowX: 'auto' }}>
        <table>
          <thead>
            <tr>
              <th>Name</th>
              <th>Folder</th>
              <th>Access key id</th>
              <th>Endpoint</th>
              <th>Region</th>
              <th>Largest file</th>
              <th>Download links</th>
              <th>Added by</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {rows.map(d => (
              <tr key={d.name}>
                <td>{d.name}</td>
                <td><code>{d.location}</code></td>
                <td><code>{d.accessKeyId ?? '-'}</code></td>
                <td className="subtle">{describeEndpoint(d.endpoint)}</td>
                <td className="subtle">{d.region ?? '-'}</td>
                <td className="subtle">{d.maxBytes === null ? "the manager's limit" : fmtBytes(d.maxBytes)}</td>
                <td className="subtle">{linksWords(d)}</td>
                <td>{d.createdBy ?? <span className="subtle">-</span>}</td>
                <td>
                  <div className="cred-actions">
                    <button type="button" className="secondary" disabled={busy} onClick={() => onEdit(d)}>Edit</button>
                    <button type="button" className="icon-btn" title="Remove" aria-label={`Remove ${d.name}`} disabled={busy} onClick={() => onRemove(d)}>
                      <DeleteIcon />
                    </button>
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="subtle">The manager's own limits apply on top of the ones shown: the lower counts.</p>
    </>
  );
}

/** The list under its last error, without state. A first load that failed can be tried again. */
export function DestinationsBody({ rows, error, busy, onEdit, onRemove, onRetry }: {
  rows: ExportDestination[] | null;
  error: string | null;
  busy: boolean;
  onEdit: (d: ExportDestination) => void;
  onRemove: (d: ExportDestination) => void;
  onRetry: () => void;
}) {
  return (
    <>
      {error && <div className="login-err">Error: {error}</div>}
      {rows !== null
        ? <DestinationsTable rows={rows} busy={busy} onEdit={onEdit} onRemove={onRemove} />
        : error
          ? <button type="button" className="secondary" onClick={onRetry}>Try again</button>
          : <div className="loading">Loading...</div>}
    </>
  );
}

/** The form of a new destination, or of an edit, without state. */
export function DestinationEditor({ edit, busy, error, onChange, onSubmit, onClose }: {
  edit: DestinationEdit;
  busy: boolean;
  error: string | null;
  onChange: (form: DestinationForm) => void;
  onSubmit: () => void;
  onClose: () => void;
}) {
  const { before, form, gone, taken } = edit;
  const field = (name: keyof DestinationForm) => ({
    value: form[name],
    onChange: (ev: React.ChangeEvent<HTMLInputElement | HTMLSelectElement>) => onChange({ ...form, [name]: ev.target.value }),
  });
  const moves = before !== null && movesKeys(before, form);
  return (
    <Modal maxWidth={720} scrollBackdrop onClose={onClose}>
      <div className="card-title">{before ? `Edit ${before.name}` : 'Add an export destination'}</div>
      <form onSubmit={ev => { ev.preventDefault(); onSubmit(); }}>
        <div className="cred-grid">
          {!before && (
            <label className="cred-wide">
              Name
              <input {...field('name')} placeholder="finance" autoFocus />
              <span className="subtle">1 to 63 lowercase letters, digits, _ or -. Users name it in an export.</span>
            </label>
          )}
          <label className="cred-wide">
            Folder
            <input {...field('location')} placeholder="s3://bucket/folder/" />
          </label>
          <label>
            Access key id
            <input {...field('accessKeyId')} autoComplete="off" />
          </label>
          <label>
            Secret access key{before ? ' (empty keeps the stored one)' : ''}
            <input type="password" {...field('secretAccessKey')} autoComplete="new-password" />
          </label>
          <label>
            Region (optional)
            <input {...field('region')} placeholder="us-east-1" />
            <span className="subtle">The bucket's region; AWS needs it outside us-east-1.</span>
          </label>
          <label>
            Endpoint (optional)
            <input {...field('endpoint')} placeholder="blank for AWS" />
            <span className="subtle">host[:port] (http:// for plain HTTP): only one the operator allows (QOD_USER_S3_ALLOWED_ENDPOINTS).</span>
          </label>
          <label>
            URL style (optional)
            <select {...field('urlStyle')}>
              <option value="">(default)</option>
              <option value="path">path</option>
              <option value="vhost">vhost</option>
            </select>
          </label>
          <label>
            Largest file, in bytes (optional)
            <input type="number" min={before ? 0 : 1} {...field('maxBytes')} />
            <span className="subtle">
              {Number(form.maxBytes) > 0 && `${fmtBytes(Number(form.maxBytes))}. `}
              The manager's own limit by default (QOD_EXPORT_MAX_BYTES).
            </span>
          </label>
          <label className="cred-wide">
            Download links
            <select {...field('links')}>
              <option value="none">none</option>
              <option value="anyone">anyone who has the link</option>
              <option value="owner">only the user who ran the export, signed in</option>
            </select>
            <span className="subtle">{linksHelp(form.links)}</span>
          </label>
          {form.links === 'anyone' && (
            <label className="cred-wide">
              Life of a download link, in seconds{before ? '' : ' (optional)'}
              <input type="number" min={1} required={before !== null} {...field('linkSeconds')} />
              <span className="subtle">
                {before
                  ? "At most the manager's maximum (QOD_EXPORT_MAX_LINK_SEC)."
                  : "By default 900, or the manager's maximum when lower (QOD_EXPORT_MAX_LINK_SEC)."}
              </span>
            </label>
          )}
        </div>
        {!gone && probesKeys(before, form) && (
          <p className="subtle">The manager checks the keys by uploading one byte in an upload it then aborts.</p>
        )}
        {moves && (
          <p className="subtle">
            A change of the folder, endpoint, region, URL style or access key id takes the secret again.
            {leavesFiles(before, form) && ' Files published until now stay where they are, and get no download link from here.'}
          </p>
        )}
        {error && <div className="login-err">Error: {error}</div>}
        {before && taken.length > 0 && (
          <p className="subtle">
            {before.name} was changed meanwhile, and these fields took its new values: {taken.map(f => FIELD_NAMES[f]).join(', ')}.
          </p>
        )}
        <div className="cred-form-actions" style={{ alignItems: 'center' }}>
          <button type="submit" style={{ flexShrink: 0 }} disabled={busy || gone || !destinationReady(before, form)}>
            {busy ? 'Saving...' : before ? 'Save changes' : 'Add destination'}
          </button>
          <button type="button" className="cancel-button" onClick={onClose} disabled={busy}>Cancel</button>
          {before && (
            <span className="subtle">
              {gone
                ? `${before.name} was removed meanwhile, so there is nothing to save.`
                : 'After any change, exports running there publish nothing, unless already completing.'}
              {!gone && (lacksLinkLife(before, form)
                ? ' Say how long a download link lives to save this.'
                : destinationUpdate(before, form) === null && ' This is what is stored: there is nothing to save.')}
            </span>
          )}
        </div>
      </form>
    </Modal>
  );
}

/** Export destinations of one tenant (`/t/:tenant/export-destinations`): the object-store folders its
  * users' query exports go to, each with keys of its own. The secret is write-only: never shown, and
  * out of this page's state once the form closes. */
export function ExportDestinationsSection({ tenant }: { tenant: string }) {
  const [rows, setRows] = useState<ExportDestination[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [editing, setEditing] = useState<DestinationEdit | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [notice, setNotice] = useState('');
  const [busy, setBusy] = useState<string | null>(null);
  const run = useRef(oneCall(setBusy));

  /** Reads the list again and answers it, or null when it could not be read. */
  const reload = useCallback(async (): Promise<ExportDestination[] | null> => {
    try {
      const { destinations } = await api.listExportDestinations(tenant);
      setRows(destinations);
      setError(null);
      return destinations;
    } catch (e) {
      setError(errorMessage(e));
      return null;
    }
  }, [tenant]);

  useEffect(() => { void reload(); }, [reload]);

  function edit(before: ExportDestination | null) {
    setEditing({ before, form: before ? destinationForm(before) : EMPTY_DESTINATION_FORM, gone: false, taken: [] });
    setFormError(null);
    setNotice('');
  }

  function save(before: ExportDestination | null, form: DestinationForm) {
    void run.current('save', async () => {
      setFormError(null);
      try {
        if (before === null) {
          const added = await api.addExportDestination(addDestinationRequest(tenant, form));
          setNotice(`Added ${added.name}.`);
        } else {
          const change = destinationUpdate(before, form);
          if (change === null) return;
          const saved = await api.updateExportDestination(change);
          setNotice(`Saved ${saved.name}.`);
        }
        setEditing(null);
        await reload();
      } catch (e) {
        setFormError(errorMessage(writeError(e, LOST)));
        const now = await reload();
        setEditing(open => open && editAfterFailedSave(open, now));
      }
    });
  }

  function remove(d: ExportDestination) {
    if (!window.confirm(removalWarning(d.name))) return;
    void run.current('remove', async () => {
      setNotice('');
      try {
        await api.removeExportDestination(tenant, d.name);
        setNotice(`Removed ${d.name}.`);
        await reload();
      } catch (e) {
        const why = errorMessage(writeError(e, LOST));
        await reload();
        setError(why);
      }
    });
  }

  return (
    <div className="card">
      <div className="cred-head" style={{ marginBottom: '0.5rem' }}>
        <div className="card-title" style={{ margin: 0 }}>Export destinations</div>
        <button type="button" disabled={rows === null || busy !== null} onClick={() => edit(null)}>Add destination</button>
      </div>
      <p className="subtle">
        The object-store folders this tenant's query exports go to, each with keys that may write there, and read
        there for download links. A folder at, under or above a database's data folder is refused. Never place a
        database there later. Published files are never deleted: set a lifecycle rule on the bucket, for incomplete
        multipart uploads too.
      </p>
      {notice && <div className="subtle" role="status">{notice}</div>}
      <DestinationsBody
        rows={rows} error={error} busy={busy !== null} onEdit={edit} onRemove={remove}
        onRetry={() => { setError(null); void reload(); }}
      />

      {editing && (
        <DestinationEditor
          edit={editing} busy={busy !== null} error={formError}
          onChange={form => setEditing(open => open && { ...open, form })}
          onSubmit={() => save(editing.before, editing.form)}
          onClose={() => { if (busy === null) setEditing(null); }}
        />
      )}
    </div>
  );
}
