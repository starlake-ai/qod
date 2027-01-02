import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter } from 'react-router-dom';
import { AuthProvider } from '../auth/AuthContext';
import Login from './Login';

const form = (path: string) => renderToStaticMarkup(
  createElement(MemoryRouter, { initialEntries: [path] }, createElement(AuthProvider, null, createElement(Login))),
);
const tenantOf = (html: string) => /value="([^"]*)"[^>]*placeholder="leave blank for superuser"|placeholder="leave blank for superuser"[^>]*value="([^"]*)"/
  .exec(html)?.slice(1).find(v => v !== undefined);

describe('the tenant of the password form', () => {
  it("is the URL's, as an export's link gives it", () => {
    expect(tenantOf(form('/exports/exp-1?tenant=acme'))).toBe('acme');
  });
  it('stays blank on a scoped page, where a superuser signs in too', () => {
    expect(tenantOf(form('/t/acme/pools'))).toBe('');
  });
});
