import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { EMPTY_DESTINATION_FORM, destinationForm, type DestinationEdit, type DestinationForm } from '../api/exports';
import type { ExportDestination } from '../api/types';
import { DestinationEditor, DestinationsBody, DestinationsTable } from './ExportDestinationsSection';

const dest: ExportDestination = {
  tenant: 'acme', name: 'finance', location: 's3://b/f/', endpoint: 'http://minio.local:9000', region: 'eu-west-1',
  urlStyle: 'path', maxBytes: 3 * 1024 * 1024, linkSeconds: 900, signedInLinks: false, accessKeyId: 'AKIA', secretSet: true,
  createdAt: '', updatedAt: '', createdBy: 'carol',
};
const noop = () => {};
const seen = (html: string) =>
  html.replace(/<\/?code>/g, '').replace(/<[^>]*>/g, ' ').replace(/&#x27;/g, "'").replace(/\s+/g, ' ');

describe('DestinationsTable', () => {
  const table = (rows: ExportDestination[], busy = false) =>
    renderToStaticMarkup(createElement(DestinationsTable, { rows, busy, onEdit: noop, onRemove: noop }));
  it('lists each destination with its limits and who added it', () => {
    const text = seen(table([dest]));
    for (const s of ['finance', 's3://b/f/', 'minio.local:9000 (plain HTTP)', 'eu-west-1', 'AKIA', '3.0 MiB', '900 s', 'carol']) {
      expect(text).toContain(s);
    }
  });
  it('says what no limit and no links mean', () => {
    const text = seen(table([{ ...dest, endpoint: null, maxBytes: null, linkSeconds: 0, createdBy: null }]));
    expect(text).toContain('AWS');
    expect(text).toContain("the manager's");
    expect(text).toContain('no links');
  });
  it('says who may use links that need a sign-in', () => {
    const text = seen(table([{ ...dest, linkSeconds: 0, signedInLinks: true }]));
    expect(text).toContain('who ran the export, signed in');
    expect(text).not.toContain('no links');
  });
  it("says that the manager's own limits apply too", () => {
    const said = "The manager's own limits apply on top of the ones shown: the lower counts.";
    expect(seen(table([dest]))).toContain(said);
    expect(seen(table([]))).not.toContain(said);
  });
  it('says what a tenant without one cannot do', () => {
    expect(seen(table([]))).toContain("No destination yet: this tenant's users cannot export.");
  });
  it('turns its buttons off while a call runs', () => {
    expect(table([dest]).match(/<button[^>]* disabled=""/g)).toBeNull();
    expect(table([dest], true).match(/<button[^>]* disabled=""/g)).toHaveLength(2);
  });
});

describe('DestinationsBody', () => {
  const body = (rows: ExportDestination[] | null, error: string | null) =>
    renderToStaticMarkup(createElement(DestinationsBody, { rows, error, busy: false, onEdit: noop, onRemove: noop, onRetry: noop }));
  it('offers to load again after a first load that failed', () => {
    expect(seen(body(null, null))).toContain('Loading...');
    const failed = seen(body(null, 'server unreachable'));
    expect(failed).toContain('Error: server unreachable');
    expect(failed).toContain('Try again');
    expect(failed).not.toContain('Loading...');
  });
  it('keeps the rows it has under an error', () => {
    const kept = seen(body([dest], 'server unreachable'));
    expect(kept).toContain('Error: server unreachable');
    expect(kept).toContain('finance');
    expect(kept).not.toContain('Try again');
  });
});

describe('DestinationEditor', () => {
  const editor = (
    before: ExportDestination | null, form: DestinationForm, busy = false, error: string | null = null, gone = false,
    taken: DestinationEdit['taken'] = [],
  ) =>
    renderToStaticMarkup(createElement(DestinationEditor, {
      edit: { before, form, gone, taken }, busy, error, onChange: noop, onSubmit: noop, onClose: noop,
    }));
  const canSave = (html: string) => !/<button type="submit"[^>]* disabled=""/.test(html);
  const ends = 'After any change, exports running there publish nothing, unless already completing.';
  const left = 'Files published until now stay where they are, and get no download link from here.';

  it('says beside its save button what a change ends', () => {
    const html = editor(dest, { ...destinationForm(dest), linkSeconds: '60' });
    const actions = html.slice(html.indexOf('cred-form-actions'));
    expect(seen(actions)).toContain(ends);
    expect(seen(actions)).toContain('Save changes');
    expect(canSave(html)).toBe(true);
    expect(seen(editor(null, EMPTY_DESTINATION_FORM))).not.toContain(ends);
  });
  it('cannot save an edit that changes nothing', () => {
    const html = editor(dest, destinationForm(dest));
    expect(canSave(html)).toBe(false);
    expect(seen(html)).toContain('This is what is stored: there is nothing to save.');
  });
  it('asks for the secret again when the keys would go elsewhere', () => {
    const moved = { ...destinationForm(dest), location: 's3://b/g/' };
    expect(canSave(editor(dest, moved))).toBe(false);
    expect(seen(editor(dest, moved))).toContain('A change of the folder, endpoint, region, URL style or access key id takes the secret again.');
    expect(seen(editor(dest, moved))).toContain(left);
    expect(canSave(editor(dest, { ...moved, secretAccessKey: 's' }))).toBe(true);
  });
  it('warns that a change of the endpoint leaves the published files without links', () => {
    expect(seen(editor(dest, { ...destinationForm(dest), endpoint: 'minio.other:9000' }))).toContain(left);
    expect(seen(editor(dest, { ...destinationForm(dest), region: 'us-east-1' }))).not.toContain(left);
  });
  it('says that the keys are tried only when the save tries them', () => {
    const tried = 'The manager checks the keys by uploading one byte in an upload it then aborts.';
    expect(seen(editor(null, EMPTY_DESTINATION_FORM))).toContain(tried);
    expect(seen(editor(dest, { ...destinationForm(dest), secretAccessKey: 's' }))).toContain(tried);
    expect(seen(editor(dest, { ...destinationForm(dest), linkSeconds: '60' }))).not.toContain(tried);
  });
  it('says that the destination is gone, and saves nothing', () => {
    const typed = { ...destinationForm(dest), secretAccessKey: 's' };
    expect(canSave(editor(dest, typed))).toBe(true);
    const html = editor(dest, typed, false, 'no such destination', true);
    expect(canSave(html)).toBe(false);
    expect(seen(html)).toContain('finance was removed meanwhile, so there is nothing to save.');
    expect(seen(html)).not.toContain('checks the keys');
    expect(seen(html)).not.toContain(ends);
  });
  it('names the fields that took a value stored meanwhile', () => {
    const now = { ...dest, region: 'us-west-2', maxBytes: 10 };
    const meanwhile = 'was changed meanwhile';
    expect(seen(editor(now, destinationForm(now), false, 'refused', false, ['region', 'maxBytes'])))
      .toContain('finance was changed meanwhile, and these fields took its new values: region, largest file.');
    expect(seen(editor(now, destinationForm(now), false, 'refused'))).not.toContain(meanwhile);
  });
  it('never fills in the secret of a stored destination', () => {
    const html = editor(dest, destinationForm(dest));
    expect(html).toMatch(/<input type="password"[^>]*value=""/);
    expect(seen(html)).toContain('Secret access key (empty keeps the stored one)');
  });
  it('offers both limits and says where their defaults come from', () => {
    const text = seen(editor(null, EMPTY_DESTINATION_FORM));
    expect(text).toContain("The manager's own limit by default (QOD_EXPORT_MAX_BYTES).");
    expect(text).toContain("By default 900, or the manager's maximum when lower (QOD_EXPORT_MAX_LINK_SEC).");
    expect(editor(null, EMPTY_DESTINATION_FORM)).not.toContain('value="900"');
    // The life of an edit's links is the one it shows, whatever the default.
    expect(seen(editor(dest, destinationForm(dest)))).not.toContain('By default 900');
    expect(seen(editor(null, { ...EMPTY_DESTINATION_FORM, maxBytes: '3145728' }))).toContain('3.0 MiB');
  });
  it('offers one kind of links, says what it means, and asks for a life only where one counts', () => {
    const shown = (links: string) => editor(dest, { ...destinationForm(dest), links });
    expect(shown('anyone')).toContain('<option value="anyone" selected="">');
    expect(seen(shown('anyone'))).toContain("Choose none when your users' browsers cannot reach the endpoint.");
    expect(seen(shown('anyone'))).toContain('Life of a download link, in seconds');
    expect(seen(shown('none'))).toContain('Users read their files in the bucket');
    const owner = seen(shown('owner'));
    expect(owner).toContain('for 30 days after the export ended');
    // The store sends the file to the browser with this choice too.
    expect(owner).toContain("Choose none when your users' browsers cannot reach the endpoint.");
    expect(owner).toContain('QOD_PUBLIC_BASE_URL');
    expect(owner).toContain('move it to qod export download first');
    for (const links of ['none', 'owner']) expect(seen(shown(links))).not.toContain('Life of a download link');
  });
  it('says what is missing when links are turned on without a life', () => {
    const none = { ...dest, linkSeconds: 0 };
    const html = editor(none, { ...destinationForm(none), links: 'anyone' });
    expect(canSave(html)).toBe(false);
    expect(seen(html)).toContain('Say how long a download link lives to save this.');
    expect(seen(html)).not.toContain('there is nothing to save');
  });
  it('is off while a save runs, and shows its error', () => {
    const typed = { ...EMPTY_DESTINATION_FORM, name: 'f', location: 's3://b/f/', accessKeyId: 'a', secretAccessKey: 's' };
    expect(canSave(editor(null, typed))).toBe(true);
    const saving = editor(null, typed, true);
    expect(canSave(saving)).toBe(false);
    expect(seen(saving)).toContain('Saving...');
    expect(seen(editor(null, typed, false, 'the keys could not write'))).toContain('Error: the keys could not write');
  });
});
