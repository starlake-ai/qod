import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import ConnectTabs from './ConnectTabs';

const cfg = { flightSqlHost: 'qod.example', flightSqlPort: 31338, flightSqlTls: true };
const render = (who: { superuser: boolean; staff: boolean }) =>
  renderToStaticMarkup(createElement(ConnectTabs, {
    token: 'qod_pat_TEST', tenant: 'acme', origin: 'https://qod.example',
    pools: [{ tenant: 'acme', tenantDb: 'acme_db', pool: 'default', status: 'ok' }],
    scope: {}, clientConfig: cfg, who,
  }));

describe('ConnectTabs', () => {
  it('gives a tenant user 8 tabs, Claude Code selected with the token', () => {
    const html = render({ superuser: false, staff: false });
    expect(html.match(/role="tab"/g)).toHaveLength(8);
    expect(html).toMatch(/role="tab"[^>]*aria-selected="true"[^>]*>Claude Code</);
    expect(html).toContain('role="tabpanel"');
    expect(html).toContain('claude mcp add');
    expect(html).toContain('qod_pat_TEST');
    expect(html).toContain('Skip certificate verification');
  });
  it('gives a superuser only the 4 MCP tabs and no SQL controls', () => {
    const html = render({ superuser: true, staff: false });
    expect(html.match(/role="tab"/g)).toHaveLength(4);
    expect(html).not.toContain('Skip certificate verification');
  });
  it('renders nothing for staff', () => {
    expect(render({ superuser: false, staff: true })).toBe('');
  });
});
