import { ApiError, errorMessage } from './client';
import type {
  ExportDestination, ExportDestinationAddRequest, ExportDestinationUpdateRequest, ExportJob,
  ExportJobResponse, ExportOpenResponse, ExportStartRequest,
} from './types';

/** How many exports one list asks for: the most the manager answers. */
export const EXPORT_LIST_LIMIT = 200;

/** Whether the export has not ended yet. */
export function isRunning(j: ExportJob): boolean {
  return j.status === 'running';
}

const STATUS_WORDS: Record<string, string> = {
  running: 'Running', succeeded: 'Succeeded', failed: 'Failed', cancelled: 'Cancelled', killed: 'Killed',
};

export function statusWords(status: string): string {
  return STATUS_WORDS[status] ?? status;
}

/** Whether an export that did not succeed may have left its file at its location all the same: its
  * last step was not confirmed, or its manager was lost before it recorded the end. */
export function fileMayBeThere(j: ExportJob): boolean {
  return j.errorCode === 'publish_unknown' || j.errorCode === 'replica_lost';
}

/** `row` with its whole statement and its error, or null while they are unknown: a listing cuts a
  * long statement and then leaves the error's text out. `read` is the export as last read on its
  * own; one read before the export ended lacks the error, so it no longer counts. */
export function wholeExport(row: ExportJob, read: ExportJob | undefined): ExportJob | null {
  if (!row.sqlTruncated) return row;
  if (!read || read.status !== row.status) return null;
  return { ...row, sql: read.sql, sqlTruncated: false, error: read.error };
}

/** The new export "Run again" asks for: the statement and options of `j`, checked like any new one.
  * `j` is an export read on its own, as a listing can cut its statement. */
export function runAgain(j: ExportJob): ExportStartRequest {
  return {
    database: j.database, pool: j.pool, sql: j.sql, destination: j.destination,
    format: j.format, spreadsheet: j.spreadsheet,
  };
}

/** `e` with `more` said after its own message. */
function withMore(e: unknown, more: string): ApiError {
  const said = errorMessage(e);
  const text = `${said}${/[.!?]$/.test(said) ? '' : '.'} ${more}`;
  return e instanceof ApiError ? new ApiError(e.status, text, e.code) : new ApiError(0, text);
}

/** Whether a write that failed as `e` may have reached the manager and been done. The manager's own
  * 503 names a code and says that nothing was done, but for the one of a control plane that did not
  * answer: the write's commit may have landed. A proxy's names none. */
function mayBeDone(e: unknown): boolean {
  if (!(e instanceof ApiError)) return true;
  return e.status >= 500 && (e.status !== 503 || e.code === undefined || e.code === 'store_unavailable');
}

/** The error to show for a write that failed as `e`: with `unknown` after it when the write may be
  * done all the same. */
export function writeError(e: unknown, unknown: string): unknown {
  return mayBeDone(e) ? withMore(e, unknown) : e;
}

/** The refusals of an export's pool: it is gone, or the exports of its database now run on another. */
const OTHER_POOL = ['pool_not_found', 'exports_pool_only'];

/** Runs the export `id` again: reads it whole first, then starts it once. When its pool can no
  * longer take it, nothing started, and the manager picks the pool. */
export async function exportAgain(id: string, calls: {
  getExport: (id: string) => Promise<ExportJobResponse>;
  startExport: (req: ExportStartRequest) => Promise<ExportJobResponse>;
}): Promise<void> {
  const { job } = await calls.getExport(id);
  const { pool, ...anyPool } = runAgain(job);
  try {
    await calls.startExport({ ...anyPool, pool }).catch((e: unknown) => {
      if (e instanceof ApiError && OTHER_POOL.includes(e.code ?? '')) return calls.startExport(anyPool);
      throw e;
    });
  } catch (e) {
    throw writeError(e, 'The manager did not say whether the export started: look at this list before you run it again.');
  }
}

/** The refusals of a download that leave the file at its location, where the user's own tools may read it. */
const FILE_AT_LOCATION = [
  'links_off', 'signed_in_links_unavailable', 'destination_changed', 'destination_not_allowed', 'file_unreadable',
];

/** The name of the file of `j`. */
export function fileName(j: ExportJob): string {
  return j.location.slice(j.location.lastIndexOf('/') + 1);
}

/** Whether `e` says that the caller has no such export to read: another user's, one that left the
  * lists, or, for platform staff, any. */
function isNoExportOfYours(e: unknown): boolean {
  return e instanceof ApiError && (e.code === 'export_not_found' || e.code === 'admin_required');
}

/** What the page of one export knows. */
export interface ExportPage {
  /** The export, once read. */
  job: ExportJob | null;
  /** The caller has no such export to read: the manager does not say whether there is one. */
  notYours: boolean;
  /** Why the last call failed. */
  error: string | null;
}

/** The page of `job` as just read, or null before its first read. */
export function pageOf(job: ExportJob | null): ExportPage {
  return { job, notYours: false, error: null };
}

/** `page` after a read or a download failed with `e`. An export the caller has no longer leaves
  * nothing of itself there: what the page showed is out of date. */
export function pageAfterFailure(page: ExportPage, e: unknown): ExportPage {
  return isNoExportOfYours(e) ? { job: null, notYours: true, error: null } : { ...page, error: errorMessage(e) };
}

/** Downloads the file of `j` through a link made for this one click. `go` navigates in place, which
  * no popup blocker sees. The page stays, as the store answers an attachment: the manager looked at
  * the file before it made the link. An error page can still take the console's place, the browser's
  * own when it cannot reach the endpoint the manager reached, or the store's when the file or the
  * keys' right to read it went meanwhile. Whoever holds a link can use it, so it goes nowhere else. */
export async function downloadExport(j: ExportJob, calls: {
  exportOpen: (id: string) => Promise<ExportOpenResponse>;
}, go: (url: string) => void): Promise<void> {
  let opened: ExportOpenResponse;
  try {
    opened = await calls.exportOpen(j.id);
  } catch (e) {
    const there = e instanceof ApiError && FILE_AT_LOCATION.includes(e.code ?? '');
    throw there ? withMore(e, `The file is at ${j.location}.`) : e;
  }
  go(opened.url);
}

/** Runs one call at a time and says which one runs, for buttons to be off meanwhile. A second call
  * while one runs, such as a double click's, does nothing. */
export function oneCall(onChange: (running: string | null) => void) {
  let busy = false;
  return async (name: string, call: () => Promise<void>): Promise<void> => {
    if (busy) return;
    busy = true;
    onChange(name);
    try {
      await call();
    } finally {
      busy = false;
      onChange(null);
    }
  };
}

/** Who may use the download links of a destination: nobody, anyone holding one, or only the user who
  * ran the export, signed in to the console. */
type Links = 'none' | 'anyone' | 'owner';

export function linksOf(d: ExportDestination): Links {
  return d.signedInLinks ? 'owner' : d.linkSeconds === 0 ? 'none' : 'anyone';
}

/** The destination form, as typed. The secret is write-only: never prefilled. */
export interface DestinationForm {
  name: string;
  location: string;
  accessKeyId: string;
  secretAccessKey: string;
  region: string;
  endpoint: string;
  urlStyle: string;
  maxBytes: string;
  /** A [[Links]]. */
  links: string;
  /** The life of a link anyone may use; counts with that choice alone. */
  linkSeconds: string;
}

export const EMPTY_DESTINATION_FORM: DestinationForm = {
  name: '', location: '', accessKeyId: '', secretAccessKey: '', region: '', endpoint: '', urlStyle: '',
  maxBytes: '', links: 'anyone', linkSeconds: '',
};

/** The form an edit of `d` opens on. */
export function destinationForm(d: ExportDestination): DestinationForm {
  return {
    name: d.name,
    location: d.location,
    accessKeyId: d.accessKeyId ?? '',
    secretAccessKey: '',
    region: d.region ?? '',
    endpoint: d.endpoint ?? '',
    urlStyle: d.urlStyle ?? '',
    maxBytes: d.maxBytes === null ? '' : String(d.maxBytes),
    links: linksOf(d),
    linkSeconds: linksOf(d) === 'anyone' ? String(d.linkSeconds) : '',
  };
}

/** What turns on links that need a sign-in. A manager of an earlier release ignores `signedInLinks`
  * and answers 200 all the same: with the 0 it gives no links, where it would go on giving ones that
  * anyone may use. */
const SIGN_INS_ON = { signedInLinks: true, linkSeconds: 0 };

/** The add request for `form`: the secret as typed, and a blank optional field left out, so that the
  * manager's own defaults apply (a link lifetime sent from here could pass its maximum). */
export function addDestinationRequest(tenant: string, form: DestinationForm): ExportDestinationAddRequest {
  const req: ExportDestinationAddRequest = {
    tenant,
    name: form.name.trim(),
    location: form.location.trim(),
    accessKeyId: form.accessKeyId.trim(),
    secretAccessKey: form.secretAccessKey,
  };
  if (form.region.trim() !== '') req.region = form.region.trim();
  if (form.endpoint.trim() !== '') req.endpoint = form.endpoint.trim();
  if (form.urlStyle !== '') req.urlStyle = form.urlStyle;
  if (form.maxBytes.trim() !== '') req.maxBytes = Number(form.maxBytes);
  if (form.links === 'owner') Object.assign(req, SIGN_INS_ON);
  if (form.links === 'none') req.linkSeconds = 0;
  if (form.links === 'anyone' && form.linkSeconds.trim() !== '') req.linkSeconds = Number(form.linkSeconds);
  return req;
}

/** A folder and an endpoint as the manager compares them with the stored ones. */
const folder = (s: string) => s.trim().replace(/\/$/, '');
const host = (s: string) => s.trim().replace(/\/$/, '').toLowerCase().replace(/^https:\/\//, '');

/** The fields of `form` that name where the keys go, or which keys, and that differ from `before`. */
function moved(before: ExportDestination, form: DestinationForm): Partial<ExportDestinationUpdateRequest> {
  const req: Partial<ExportDestinationUpdateRequest> = {};
  if (folder(form.location) !== folder(before.location)) req.location = form.location.trim();
  if (form.accessKeyId.trim() !== (before.accessKeyId ?? '')) req.accessKeyId = form.accessKeyId.trim();
  if (form.region.trim() !== (before.region ?? '')) req.region = form.region.trim();
  if (host(form.endpoint) !== host(before.endpoint ?? '')) req.endpoint = form.endpoint.trim();
  if (form.urlStyle !== (before.urlStyle ?? '')) req.urlStyle = form.urlStyle;
  return req;
}

/** Whether an edit sends the keys elsewhere or changes the key id: it then takes the secret again. */
export function movesKeys(before: ExportDestination, form: DestinationForm): boolean {
  return Object.keys(moved(before, form)).length > 0;
}

/** Whether a save has the manager try the keys in the bucket: a new destination, keys sent elsewhere
  * or a secret typed. An edit of the limits alone does not. */
export function probesKeys(before: ExportDestination | null, form: DestinationForm): boolean {
  return before === null || movesKeys(before, form) || form.secretAccessKey !== '';
}

/** Whether an edit leaves the files published until now behind: outside the folder, where the
  * manager makes no link, or at another endpoint, where it looks for them no more. */
export function leavesFiles(before: ExportDestination, form: DestinationForm): boolean {
  return !`${folder(before.location)}/`.startsWith(`${folder(form.location)}/`)
    || host(form.endpoint) !== host(before.endpoint ?? '');
}

/** What an edit changes of the download links. The two kinds exclude each other; the manager leaves
  * no life behind when links that need a sign-in are turned off. */
function changedLinks(
  before: ExportDestination, form: DestinationForm,
): Pick<ExportDestinationUpdateRequest, 'signedInLinks' | 'linkSeconds'> {
  if (form.links === 'owner') return before.signedInLinks ? {} : SIGN_INS_ON;
  const life = form.links === 'none' ? '0' : form.linkSeconds.trim();
  const stored = before.signedInLinks ? 0 : before.linkSeconds;
  return {
    ...(before.signedInLinks && { signedInLinks: false }),
    ...(life !== '' && Number(life) !== stored && { linkSeconds: Number(life) }),
  };
}

/** Whether an edit chose links anyone may use and does not say yet how long they live: there is no
  * default for a destination that gave none. */
export function lacksLinkLife(before: ExportDestination | null, form: DestinationForm): boolean {
  return before !== null && form.links === 'anyone' && linksOf(before) !== 'anyone' && form.linkSeconds.trim() === '';
}

/** The update an edit sends: only what it changes, and the secret when one was typed. Null when it
  * changes nothing: a save then would only end the exports running there. */
export function destinationUpdate(
  before: ExportDestination, form: DestinationForm,
): ExportDestinationUpdateRequest | null {
  const req: ExportDestinationUpdateRequest = { tenant: before.tenant, name: before.name, ...moved(before, form) };
  if (Number(form.maxBytes) !== (before.maxBytes ?? 0)) req.maxBytes = Number(form.maxBytes);
  Object.assign(req, changedLinks(before, form));
  if (form.secretAccessKey !== '') req.secretAccessKey = form.secretAccessKey;
  return Object.keys(req).length > 2 ? req : null;
}

/** Whether `form` can be saved, as a new destination or as an edit of `before`. */
export function destinationReady(before: ExportDestination | null, form: DestinationForm): boolean {
  if (form.location.trim() === '' || form.accessKeyId.trim() === '') return false;
  if (before === null) return form.name.trim() !== '' && form.secretAccessKey !== '';
  if (lacksLinkLife(before, form)) return false;
  return destinationUpdate(before, form) !== null && (!movesKeys(before, form) || form.secretAccessKey !== '');
}

/** The form while it is open. */
export interface DestinationEdit {
  /** The stored destination an edit compares with, null for a new one. */
  before: ExportDestination | null;
  form: DestinationForm;
  /** Whether the tenant no longer has that destination. */
  gone: boolean;
  /** The fields left as they were that took a value stored meanwhile, at the last save that failed. */
  taken: (keyof DestinationForm)[];
}

/** The open form after a save that failed, `rows` being the list read after it (null when it could
  * not be): it compares with the destination as it is now. What was typed stays. A field left as it
  * was takes the value stored now, or the next save would undo another admin's change. */
export function editAfterFailedSave(edit: DestinationEdit, rows: ExportDestination[] | null): DestinationEdit {
  const { before, form } = edit;
  if (before === null || rows === null) return edit;
  const now = rows.find(d => d.name === before.name);
  if (now === undefined) return { ...edit, gone: true, taken: [] };
  const opened = destinationForm(before);
  const stored = destinationForm(now);
  const taken = (Object.keys(form) as (keyof DestinationForm)[])
    .filter(field => form[field] === opened[field] && stored[field] !== opened[field]);
  const next = { ...form };
  for (const field of taken) next[field] = stored[field];
  return { before: now, form: next, gone: false, taken };
}

export function removalWarning(name: string): string {
  return `Remove ${name}? Exports running there publish nothing, unless already completing. ` +
    'Published files stay, without download links.';
}
