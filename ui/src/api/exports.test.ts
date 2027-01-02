import { describe, expect, it, vi } from 'vitest';
import { ApiError, errorMessage } from './client';
import {
  EMPTY_DESTINATION_FORM, addDestinationRequest, destinationForm, destinationReady, destinationUpdate,
  downloadExport, editAfterFailedSave, exportAgain, fileMayBeThere, fileName, isRunning,
  lacksLinkLife, leavesFiles, linksOf, movesKeys, oneCall,
  pageAfterFailure, pageOf, probesKeys, removalWarning, runAgain, statusWords, wholeExport, writeError, type DestinationEdit,
} from './exports';
import type { ExportDestination, ExportJob } from './types';

const job = (status: string, more: Partial<ExportJob> = {}): ExportJob => ({
  id: 'exp-1', tenant: 'acme', user: 'alice', destination: 'finance', database: 'sales', pool: 'bi',
  sql: 'SELECT 1', sqlTruncated: false, format: 'csv', spreadsheet: true, status, tries: 1,
  location: 's3://b/f/alice/x.csv', rows: null, bytes: null, errorCode: null, error: null,
  createdAt: '2026-12-26T10:00:00Z', finishedAt: null, ...more,
});

const dest: ExportDestination = {
  tenant: 'acme', name: 'finance', location: 's3://b/f/', endpoint: null, region: 'eu-west-1',
  urlStyle: null, maxBytes: null, linkSeconds: 900, signedInLinks: false, accessKeyId: 'AKIA', secretSet: true,
  createdAt: '', updatedAt: '', createdBy: 'carol',
};
const edited = (more: Partial<typeof EMPTY_DESTINATION_FORM>) => ({ ...destinationForm(dest), ...more });

describe('an export', () => {
  it('runs again with its own statement and options', () => {
    expect(runAgain(job('failed'))).toEqual({
      database: 'sales', pool: 'bi', sql: 'SELECT 1', destination: 'finance', format: 'csv', spreadsheet: true,
    });
  });
  it('is running, or has ended', () => {
    expect(isRunning(job('running'))).toBe(true);
    expect(isRunning(job('cancelled'))).toBe(false);
  });
  it('says its status in words, and one it does not know as it came', () => {
    expect(['running', 'succeeded', 'failed', 'cancelled', 'killed'].map(statusWords))
      .toEqual(['Running', 'Succeeded', 'Failed', 'Cancelled', 'Killed']);
    expect(statusWords('paused')).toBe('paused');
  });
  it('may have left its file when its last step was not confirmed or its replica was lost', () => {
    expect(fileMayBeThere(job('failed', { errorCode: 'publish_unknown' }))).toBe(true);
    expect(fileMayBeThere(job('failed', { errorCode: 'replica_lost' }))).toBe(true);
    expect(fileMayBeThere(job('failed', { errorCode: 'timeout' }))).toBe(false);
    expect(fileMayBeThere(job('succeeded'))).toBe(false);
  });
});

describe("an export's page", () => {
  const done = job('succeeded');
  it('names the file by the end of its location', () => {
    expect(fileName(job('succeeded'))).toBe('x.csv');
  });
  it('keeps nothing of an export the manager says is not there', () => {
    for (const before of [pageOf(null), pageOf(job('running')), { ...pageOf(done), error: 'boom' }]) {
      for (const e of [new ApiError(404, 'no such export', 'export_not_found'), new ApiError(403, 'admins only', 'admin_required')]) {
        expect(pageAfterFailure(before, e)).toEqual({ job: null, notYours: true, error: null });
      }
    }
  });
  it('keeps the export through any other failure, and says why', () => {
    for (const e of [new ApiError(503, 'try again', 'store_unavailable'), new TypeError('try again')]) {
      expect(pageAfterFailure(pageOf(done), e)).toEqual({ job: done, notYours: false, error: errorMessage(e) });
    }
  });
  it('shows an export read after all, and no failure before it', () => {
    expect(pageOf(done)).toEqual({ job: done, notYours: false, error: null });
  });
});

describe('wholeExport', () => {
  const cut = job('failed', { sql: 'SELECT ', sqlTruncated: true, errorCode: 'failed' });
  const read = job('failed', { errorCode: 'failed', error: 'boom' });
  it('is the row itself when the listing cut nothing', () => {
    expect(wholeExport(read, undefined)).toBe(read);
  });
  it('is unknown for a cut row until the export was read', () => {
    expect(wholeExport(cut, undefined)).toBeNull();
    expect(wholeExport(cut, read)).toMatchObject({ sql: 'SELECT 1', sqlTruncated: false, error: 'boom' });
  });
  it('is unknown again once the export ended after it was read: its error has a text by now', () => {
    expect(wholeExport(cut, job('running'))).toBeNull();
  });
});

describe('exportAgain', () => {
  const cut = job('failed', { sql: 'SELECT ', sqlTruncated: true });
  const whole = job('failed', { sql: 'SELECT 1 FROM a_long_statement' });
  it('reads the whole statement first, as a listing cuts it', async () => {
    const start = vi.fn(async () => ({ job: job('running') }));
    await exportAgain(cut.id, { getExport: async () => ({ job: whole }), startExport: start });
    expect(start).toHaveBeenCalledTimes(1);
    expect(start).toHaveBeenCalledWith(expect.objectContaining({ sql: 'SELECT 1 FROM a_long_statement' }));
  });
  it('starts nothing when the export cannot be read, and says only why', async () => {
    const start = vi.fn(async () => ({ job: job('running') }));
    await expect(exportAgain(cut.id, {
      getExport: async () => { throw new ApiError(404, 'no such export', 'export_not_found'); }, startExport: start,
    })).rejects.toThrow(/^no such export$/);
    expect(start).not.toHaveBeenCalled();
  });
  it.each([
    new ApiError(404, "database 'sales' has no pool 'bi'", 'pool_not_found'),
    new ApiError(400, "exports of database 'sales' run on pool 'exports'", 'exports_pool_only'),
  ])('starts without its pool when that pool cannot take it, as nothing started: $code', async gone => {
    const start = vi.fn(async () => ({ job: job('running') })).mockRejectedValueOnce(gone);
    await exportAgain(cut.id, { getExport: async () => ({ job: whole }), startExport: start });
    const { pool, ...anyPool } = runAgain(whole);
    expect(pool).toBe('bi');
    expect(start.mock.calls).toEqual([[runAgain(whole)], [anyPool]]);
    const never = vi.fn(async () => { throw gone; });
    await expect(exportAgain(cut.id, { getExport: async () => ({ job: whole }), startExport: never })).rejects.toBe(gone);
    expect(never).toHaveBeenCalledTimes(2);
  });
  const refused = (e: unknown) =>
    exportAgain(cut.id, { getExport: async () => ({ job: whole }), startExport: async () => { throw e; } });
  it('keeps a refusal as the manager worded it', async () => {
    await expect(refused(new ApiError(409, 'you already run an export', 'export_running')))
      .rejects.toThrow(/^you already run an export$/);
    await expect(refused(new ApiError(503, 'the manager is stopping; try again shortly', 'manager_stopping')))
      .rejects.toThrow(/^the manager is stopping; try again shortly$/);
  });
  it('says that the export may have started when the answer is lost', async () => {
    const may = /The manager did not say whether the export started: look at this list before you run it again\.$/;
    await expect(refused(new TypeError('Failed to fetch'))).rejects.toThrow(may);
    await expect(refused(new ApiError(502, 'Bad Gateway'))).rejects.toThrow(may);
    // A proxy's 503 names no code; the manager's own does, and says why nothing started, but for the
    // one of a control plane that did not answer.
    await expect(refused(new ApiError(503, 'Service Unavailable'))).rejects.toThrow(may);
    await expect(refused(new ApiError(503, 'the control plane is down', 'store_unavailable'))).rejects.toThrow(may);
  });
});

describe('downloadExport', () => {
  const done = job('succeeded');
  it('goes to a fresh link in place', async () => {
    const go = vi.fn();
    await downloadExport(done, { exportOpen: async () => ({ url: 'https://s3/x?sig=1', expiresAt: '' }) }, go);
    expect(go).toHaveBeenCalledWith('https://s3/x?sig=1');
  });
  const refused = async (e: unknown) => {
    const go = vi.fn();
    const why = await downloadExport(done, { exportOpen: async () => { throw e; } }, go).catch(String);
    expect(go).not.toHaveBeenCalled();
    return why;
  };
  it('says where the file is when no link to it can be made', async () => {
    expect(await refused(new ApiError(409, 'the destination gives no download links', 'links_off')))
      .toContain('the destination gives no download links. The file is at s3://b/f/alice/x.csv.');
    for (const code of ['signed_in_links_unavailable', 'destination_changed', 'destination_not_allowed', 'file_unreadable']) {
      expect(await refused(new ApiError(409, 'no link', code))).toContain('no link. The file is at s3://b/f/alice/x.csv.');
    }
  });
  it('says nothing of where the file is once it is gone, or for any other failure', async () => {
    expect(await refused(new ApiError(409, 'the file is no longer there', 'file_gone'))).toBe('Error: the file is no longer there');
    expect(await refused(new ApiError(503, 'try again', 'store_failed'))).not.toContain('s3://');
  });
});

describe('oneCall', () => {
  it('runs one call at a time, so a double click sends once', async () => {
    const seen: (string | null)[] = [];
    const run = oneCall(k => seen.push(k));
    let end = () => {};
    const call = vi.fn(() => new Promise<void>(r => { end = r; }));
    const first = run('again:exp-1', call);
    await run('again:exp-1', call);
    await run('cancel:exp-2', call);
    expect(call).toHaveBeenCalledTimes(1);
    expect(seen).toEqual(['again:exp-1']);
    end();
    await first;
    expect(seen).toEqual(['again:exp-1', null]);
  });
  it('takes the next call after one that failed', async () => {
    const run = oneCall(() => {});
    await expect(run('a', async () => { throw new Error('no'); })).rejects.toThrow('no');
    const next = vi.fn(async () => {});
    await run('b', next);
    expect(next).toHaveBeenCalledTimes(1);
  });
});

describe('a new destination', () => {
  const form = {
    ...EMPTY_DESTINATION_FORM, name: ' finance ', location: ' s3://b/f/ ', accessKeyId: ' AKIA ', secretAccessKey: ' s e ',
  };
  it('sends what was typed, the secret untouched, and no limit of its own', () => {
    expect(addDestinationRequest('acme', form)).toEqual({
      tenant: 'acme', name: 'finance', location: 's3://b/f/', accessKeyId: 'AKIA', secretAccessKey: ' s e ',
    });
  });
  it('sends the limits an admin typed', () => {
    expect(addDestinationRequest('acme', { ...form, region: 'eu-west-1', urlStyle: 'path', maxBytes: '1048576', linkSeconds: '60' }))
      .toMatchObject({ region: 'eu-west-1', urlStyle: 'path', maxBytes: 1048576, linkSeconds: 60 });
  });
  it('gives links to anyone unless told otherwise, and one kind of links at a time', () => {
    expect(form.links).toBe('anyone');
    // A life typed before another choice was made goes nowhere.
    const none = addDestinationRequest('acme', { ...form, links: 'none', linkSeconds: '60' });
    expect([none.linkSeconds, none.signedInLinks]).toEqual([0, undefined]);
    const owner = addDestinationRequest('acme', { ...form, links: 'owner', linkSeconds: '60' });
    expect([owner.linkSeconds, owner.signedInLinks]).toEqual([0, true]);
  });
  it('is ready once it has a name, a folder and both keys', () => {
    expect(destinationReady(null, form)).toBe(true);
    for (const field of ['name', 'location', 'accessKeyId', 'secretAccessKey'] as const) {
      expect(destinationReady(null, { ...form, [field]: '' })).toBe(false);
    }
  });
});

describe('an edit of a destination', () => {
  it('opens on what is stored, never on the secret', () => {
    expect(destinationForm(dest)).toEqual({
      name: 'finance', location: 's3://b/f/', accessKeyId: 'AKIA', secretAccessKey: '', region: 'eu-west-1',
      endpoint: '', urlStyle: '', maxBytes: '', links: 'anyone', linkSeconds: '900',
    });
  });
  it('opens on the kind of links stored, with a life for those anyone may use alone', () => {
    const kind = (d: ExportDestination) => [linksOf(d), destinationForm(d).links, destinationForm(d).linkSeconds];
    expect(kind(dest)).toEqual(['anyone', 'anyone', '900']);
    expect(kind({ ...dest, linkSeconds: 0 })).toEqual(['none', 'none', '']);
    expect(kind({ ...dest, linkSeconds: 0, signedInLinks: true })).toEqual(['owner', 'owner', '']);
  });
  it('sends the kind of links it changes to, and a life of 0 beside a sign-in', () => {
    const none = { ...dest, linkSeconds: 0 };
    const owner = { ...none, signedInLinks: true };
    const change = (d: ExportDestination, links: string, linkSeconds = destinationForm(d).linkSeconds) => {
      const req = destinationUpdate(d, { ...destinationForm(d), links, linkSeconds });
      return req && { signedInLinks: req.signedInLinks, linkSeconds: req.linkSeconds };
    };
    expect(change(dest, 'none')).toEqual({ signedInLinks: undefined, linkSeconds: 0 });
    expect(change(dest, 'owner', '60')).toEqual({ signedInLinks: true, linkSeconds: 0 });
    expect(change(none, 'owner')).toEqual({ signedInLinks: true, linkSeconds: 0 });
    expect(change(none, 'anyone', '60')).toEqual({ signedInLinks: undefined, linkSeconds: 60 });
    expect(change(owner, 'none')).toEqual({ signedInLinks: false, linkSeconds: undefined });
    expect(change(owner, 'anyone', '60')).toEqual({ signedInLinks: false, linkSeconds: 60 });
    expect(change(owner, 'owner', '60')).toBeNull();
  });
  it('waits for a life when it turns on links anyone may use', () => {
    for (const before of [{ ...dest, linkSeconds: 0 }, { ...dest, linkSeconds: 0, signedInLinks: true }]) {
      const form = { ...destinationForm(before), links: 'anyone' };
      expect(lacksLinkLife(before, form)).toBe(true);
      expect(destinationReady(before, form)).toBe(false);
      expect(destinationReady(before, { ...form, linkSeconds: '60' })).toBe(true);
    }
    expect(lacksLinkLife(null, EMPTY_DESTINATION_FORM)).toBe(false);
    expect(lacksLinkLife(dest, edited({ linkSeconds: '' }))).toBe(false);
  });
  it('sends only what it changes', () => {
    expect(destinationUpdate(dest, edited({ linkSeconds: '60' }))).toEqual({ tenant: 'acme', name: 'finance', linkSeconds: 60 });
    expect(destinationUpdate(dest, edited({ location: 's3://b/g/', secretAccessKey: 'new' }))).toEqual({
      tenant: 'acme', name: 'finance', location: 's3://b/g/', secretAccessKey: 'new',
    });
  });
  it('clears a region, an endpoint, a URL style and a size limit emptied', () => {
    const held = { ...dest, endpoint: 'minio.local', urlStyle: 'path', maxBytes: 10 };
    expect(destinationUpdate(held, { ...destinationForm(held), region: '', endpoint: '', urlStyle: '', maxBytes: '' }))
      .toEqual({ tenant: 'acme', name: 'finance', region: '', endpoint: '', urlStyle: '', maxBytes: 0 });
  });
  it('sends nothing when nothing changed: any save ends the exports running there', () => {
    expect(destinationUpdate(dest, edited({}))).toBeNull();
    // Other spellings of what is stored, which the manager reads alike.
    expect(destinationUpdate(dest, edited({ location: ' s3://b/f ', region: ' eu-west-1 ', maxBytes: '0', linkSeconds: '' }))).toBeNull();
    const held = { ...dest, endpoint: 'minio.local:9000' };
    expect(destinationUpdate(held, { ...destinationForm(held), endpoint: 'https://MinIO.local:9000/' })).toBeNull();
    expect(destinationReady(dest, edited({}))).toBe(false);
  });
  it('knows when it moves the keys, and is then ready only with the secret', () => {
    expect(movesKeys(dest, edited({ links: 'none', maxBytes: '5' }))).toBe(false);
    expect(destinationReady(dest, edited({ links: 'none' }))).toBe(true);
    for (const moved of [{ location: 's3://b/g/' }, { accessKeyId: 'AKIB' }, { region: '' }, { endpoint: 'h' }, { urlStyle: 'path' }]) {
      expect(movesKeys(dest, edited(moved))).toBe(true);
      expect(destinationReady(dest, edited(moved))).toBe(false);
      expect(destinationReady(dest, edited({ ...moved, secretAccessKey: 's' }))).toBe(true);
    }
  });
  it('leaves the published files behind when their folder is no longer in the destination', () => {
    expect(leavesFiles(dest, edited({ location: 's3://b/g/' }))).toBe(true);
    expect(leavesFiles(dest, edited({ location: 's3://b/f/new/' }))).toBe(true);
    const deep = { ...dest, location: 's3://b/f/deep/' };
    expect(leavesFiles(deep, { ...destinationForm(deep), location: 's3://b/f' })).toBe(false);
    expect(leavesFiles(dest, edited({ region: 'us-east-1' }))).toBe(false);
  });
  it('leaves them behind at another endpoint too', () => {
    expect(leavesFiles(dest, edited({ endpoint: 'minio.local:9000' }))).toBe(true);
    const held = { ...dest, endpoint: 'minio.local:9000' };
    expect(leavesFiles(held, { ...destinationForm(held), endpoint: '' })).toBe(true);
    expect(leavesFiles(held, { ...destinationForm(held), endpoint: 'https://MinIO.local:9000/' })).toBe(false);
  });
  it('has the keys tried when they move or are typed, and not for its limits alone', () => {
    expect(probesKeys(null, EMPTY_DESTINATION_FORM)).toBe(true);
    expect(probesKeys(dest, edited({}))).toBe(false);
    expect(probesKeys(dest, edited({ links: 'owner', maxBytes: '5' }))).toBe(false);
    expect(probesKeys(dest, edited({ region: 'us-east-1' }))).toBe(true);
    expect(probesKeys(dest, edited({ secretAccessKey: 's' }))).toBe(true);
  });
  it('is not ready without a folder or a key id', () => {
    expect(destinationReady(dest, edited({ location: ' ', secretAccessKey: 's' }))).toBe(false);
    expect(destinationReady(dest, edited({ accessKeyId: '', secretAccessKey: 's' }))).toBe(false);
  });
});

describe('the open form after a save that failed', () => {
  const typed = edited({ location: 's3://b/g/', secretAccessKey: 's', linkSeconds: '60' });
  const open: DestinationEdit = { before: dest, form: typed, gone: false, taken: [] };
  const other = { ...dest, name: 'other' };
  it('compares with the row as it is now, and keeps what was typed', () => {
    const now = { ...dest, linkSeconds: 60, updatedAt: 'later' };
    const after = editAfterFailedSave(open, [other, now]);
    expect(after).toEqual({ before: now, form: typed, gone: false, taken: [] });
    expect(destinationUpdate(dest, after.form)).toHaveProperty('linkSeconds');
    expect(destinationUpdate(now, after.form)).toEqual({
      tenant: 'acme', name: 'finance', location: 's3://b/g/', secretAccessKey: 's',
    });
  });
  it('never undoes what another admin changed meanwhile in a field left as it was', () => {
    const now = { ...dest, region: 'us-west-2', maxBytes: 10 };
    const after = editAfterFailedSave(open, [now]);
    expect(after.form).toEqual({ ...typed, region: 'us-west-2', maxBytes: '10' });
    expect(after.taken).toEqual(['region', 'maxBytes']);
    expect(Object.keys(destinationUpdate(now, after.form)!)).toEqual(['tenant', 'name', 'location', 'linkSeconds', 'secretAccessKey']);
  });
  it('changes nothing once the save turns out to be done', () => {
    const limits = { ...open, form: edited({ linkSeconds: '60' }) };
    const { before, form } = editAfterFailedSave(limits, [{ ...dest, linkSeconds: 60 }]);
    expect(destinationReady(before, form)).toBe(false);
  });
  it('knows that the destination is gone', () => {
    expect(editAfterFailedSave(open, [other])).toEqual({ ...open, gone: true, taken: [] });
  });
  it('stays as it is when the list could not be read, and for a new destination', () => {
    expect(editAfterFailedSave(open, null)).toBe(open);
    const adding = { ...open, before: null };
    expect(editAfterFailedSave(adding, [dest])).toBe(adding);
  });
});

describe('writeError', () => {
  const lost = 'The change may have been made: look at the list before you try again.';
  it('adds what is unknown to a lost answer, and nothing to a refusal', () => {
    expect(errorMessage(writeError(new TypeError('Failed to fetch'), lost)))
      .toBe(`TypeError: Failed to fetch. ${lost}`);
    expect(errorMessage(writeError(new ApiError(504, 'Gateway Timeout'), lost))).toBe(`Gateway Timeout. ${lost}`);
    const refusal = new ApiError(400, 'the secret is needed', 'secret_required');
    expect(writeError(refusal, lost)).toBe(refusal);
  });
});

describe('removalWarning', () => {
  it('says what becomes of running exports and of published files', () => {
    expect(removalWarning('finance')).toBe(
      'Remove finance? Exports running there publish nothing, unless already completing. ' +
      'Published files stay, without download links.');
  });
});
