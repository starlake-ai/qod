import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import CatalogComment from './CatalogComment';

const html = (of: { comment?: string | null; commentTruncated?: boolean }) =>
  renderToStaticMarkup(createElement(CatalogComment, { of }));

describe('CatalogComment', () => {
  it('shows nothing without a comment', () => {
    expect(html({ comment: null, commentTruncated: false })).toBe('');
    expect(html({})).toBe('');
  });

  it('shows the comment as text, never as markup', () => {
    expect(html({ comment: 'net of <b>tax</b>', commentTruncated: false }))
      .toBe('<span class="catalog-comment">net of &lt;b&gt;tax&lt;/b&gt;</span>');
  });

  it('marks a comment the server cut', () => {
    const out = html({ comment: 'long', commentTruncated: true });
    expect(out).toContain('long…');
    expect(out).toContain('title="Only the start of a long comment is shown"');
  });
});
