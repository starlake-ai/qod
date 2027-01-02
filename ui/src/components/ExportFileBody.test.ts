import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import type { ExportJob } from '../api/types';
import { ApiError } from '../api/client';
import { pageAfterFailure, pageOf } from '../api/exports';
import { ExportFileBody, type ExportFileBodyProps } from './ExportFileBody';

const job = (more: Partial<ExportJob> = {}): ExportJob => ({
  id: 'exp-1', tenant: 'acme', user: 'alice', destination: 'finance', database: 'sales', pool: 'bi',
  sql: 'SELECT 1', sqlTruncated: false, format: 'csv', spreadsheet: true, status: 'succeeded', tries: 1,
  location: 's3://b/f/alice/2026-12-27-exp-1.csv', rows: 3, bytes: 2048, errorCode: null, error: null,
  createdAt: '2026-12-26T10:00:00Z', finishedAt: '2026-12-26T10:01:00Z', ...more,
});
const noop = () => {};
const page = (more: Partial<ExportFileBodyProps> = {}) => renderToStaticMarkup(createElement(ExportFileBody, {
  job: null, notYours: false, error: null, busy: false, username: 'alice', tenant: 'acme',
  onRead: noop, onDownload: noop, onSignOut: noop, ...more,
}));
const seen = (html: string) =>
  html.replace(/<\/?code>/g, '').replace(/<[^>]*>/g, ' ').replace(/&#x27;/g, "'").replace(/\s+/g, ' ');
const SIGN_OUT = 'Sign in as someone else';

describe('ExportFileBody', () => {
  it("offers its owner the file, by name and size", () => {
    const text = seen(page({ job: job() }));
    expect(text).toContain('2026-12-27-exp-1.csv (2.0 KiB)');
    expect(text).toContain('Download');
    expect(text).not.toContain(SIGN_OUT);
    expect(page({ job: job() })).not.toContain('disabled');
    expect(page({ job: job(), busy: true })).toMatch(/<button[^>]* disabled="">Downloading\.\.\./);
  });
  it('tells an administrator whose file it is, and leaves the refusal to the manager', () => {
    const text = seen(page({ job: job(), username: 'carol' }));
    expect(text).toContain('alice ran this export, and only they can download its file.');
    expect(text).toContain('You are signed in as carol of tenant acme.');
    expect(text).toContain(SIGN_OUT);
    expect(text).toContain('Download');
    // The same name in another tenant is another user.
    expect(seen(page({ job: job(), tenant: null }))).toContain('You are signed in as alice.');
  });
  it('says what may have become of an export the caller cannot read, and who is signed in', () => {
    const text = seen(page({ notYours: true, username: 'bob' }));
    expect(text).toContain('This export belongs to another user, or it ended more than 30 days ago.');
    expect(text).toContain('You are signed in as bob of tenant acme.');
    expect(text).toContain(SIGN_OUT);
    expect(text).not.toContain('Loading');
    expect(text).not.toContain('Download ');
  });
  it('shows nothing else once the export it showed is gone', () => {
    const gone = new ApiError(404, 'no such export', 'export_not_found');
    for (const before of [job(), job({ status: 'running', bytes: null })]) {
      const text = seen(page(pageAfterFailure(pageOf(before), gone)));
      expect(text).toBe(seen(page({ notYours: true })));
      for (const old of ['exp-1.csv', 'Download', 'Running', 'Look again', 'Error']) expect(text).not.toContain(old);
    }
  });
  it('says why there is no file, and where one may be', () => {
    const failed = seen(page({ job: job({ status: 'failed', errorCode: 'too_large', error: 'past 1 MiB' }) }));
    expect(failed).toContain('Failed');
    expect(failed).toContain('too_large: past 1 MiB');
    expect(failed).not.toContain('Download ');
    const unknown = seen(page({ job: job({ status: 'failed', errorCode: 'publish_unknown', error: 'no answer' }) }));
    expect(unknown).toContain('The file may be at s3://b/f/alice/2026-12-27-exp-1.csv');
  });
  it('looks again at one that is still running', () => {
    const text = seen(page({ job: job({ status: 'running', bytes: null }) }));
    expect(text).toContain('Running');
    expect(text).toContain('Look again');
    expect(seen(page({ job: job({ status: 'cancelled' }) }))).not.toContain('Look again');
  });
  it('shows why a call failed, and reads again an export it has not read', () => {
    expect(seen(page())).toContain('Loading...');
    const unread = seen(page({ error: 'server unreachable' }));
    expect(unread).toContain('Error: server unreachable');
    expect(unread).toContain('Try again');
    expect(unread).not.toContain('Loading');
    const refused = seen(page({ job: job(), error: 'the file is no longer there' }));
    expect(refused).toContain('Error: the file is no longer there');
    expect(refused).toContain('Download');
    expect(refused).not.toContain('Try again');
  });
});
