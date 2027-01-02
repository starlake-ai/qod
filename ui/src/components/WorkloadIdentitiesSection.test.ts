import { describe, expect, it } from 'vitest';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { EMPTY_ISSUER_FORM } from '../api/workloadIdentity';
import type { WorkloadIssuer } from '../api/types';
import { CheckCommandText, IssuerEditFields, IssuerKindFields, IssuerRow, IssuerRowActions, IssuersTable } from './WorkloadIdentitiesSection';

const render = (kind: string) =>
  renderToStaticMarkup(createElement(IssuerKindFields, { form: { ...EMPTY_ISSUER_FORM, kind }, onChange: () => {} }));

describe('IssuerKindFields', () => {
  it('asks an aws issuer for its regions, and nothing else', () => {
    const html = render('aws');
    expect(html).toContain('Regions');
    expect(html).not.toContain('Entra tenant id');
    expect(html).not.toContain('Google Cloud issuer');
  });

  it('asks an azure issuer for its Entra tenant, and for no regions', () => {
    const html = render('azure');
    expect(html).toContain('Entra tenant id');
    expect(html).not.toContain('Regions');
    expect(html).not.toContain('Google Cloud issuer');
  });

  it('asks a gcp issuer for nothing, and says what it accepts and how to map', () => {
    const html = render('gcp');
    expect(html).not.toContain('<input');
    expect(html).toContain("ID tokens Google signs for the issuer&#x27;s audience");
    expect(html).toContain('by its unique id');
  });

  it('asks an oidc issuer for its URL and, optionally, its keys, with the preset note', () => {
    const html = renderToStaticMarkup(
      createElement(IssuerKindFields, {
        form: { ...EMPTY_ISSUER_FORM, kind: 'oidc' },
        onChange: () => {},
        note: 'aws eks describe-cluster',
      }),
    );
    expect(html).toContain('Issuer URL');
    expect(html).toContain('Signing keys');
    expect(html).toContain('aws eks describe-cluster');
    expect(html).toContain('serviceAccountToken');
    expect(html).not.toContain('Regions');
  });

  it('shows no field for a kind it does not know', () => {
    expect(render('ldap')).toBe('');
  });

  it("gives an oidc issuer's keys 8 rows, and lets a preset's long URL wrap", () => {
    const html = renderToStaticMarkup(
      createElement(IssuerKindFields, {
        form: { ...EMPTY_ISSUER_FORM, kind: 'oidc' },
        onChange: () => {},
        note: 'https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>:',
      }),
    );
    expect(html).toMatch(/<textarea[^>]*rows="8"/);
    expect(html).toMatch(/<p class="subtle" style="overflow-wrap:anywhere">https:\/\/container/);
  });
});

const issuer = (kind: string, config: Record<string, unknown>): WorkloadIssuer => ({
  name: 'k8s-keys', kind, config, issuerKey: `${kind}:x`, audience: null, effectiveAudience: 'aud.example.com',
  createdAt: 0, updatedAt: 0,
});

/** The declarations of the inline style on the element `pattern` finds, its one group being the
  * style attribute's value. */
function declarationsOf(html: string, pattern: RegExp): string[] {
  const m = html.match(pattern);
  expect(m, String(pattern)).not.toBeNull();
  return m![1].split(';').map(d => d.trim()).filter(Boolean);
}

describe('IssuerRowActions', () => {
  const actions = (i: WorkloadIssuer) =>
    renderToStaticMarkup(createElement(IssuerRowActions, { issuer: i, onEdit: () => {}, onRemove: () => {} }));

  it('offers Edit on every oidc issuer, beside the remove icon on one line, as a secondary button', () => {
    for (const config of [{ issuerUrl: 'https://k8s.example.com' }, { issuerUrl: 'https://k8s.example.com', jwks: { keys: [] } }]) {
      const html = actions(issuer('oidc', config));
      expect(html).toContain('<button type="button" class="secondary"');
      expect(html).toContain('>Edit</button>');
      expect(html).toContain('aria-label="Edit k8s-keys"');
      expect(html).toContain('aria-label="Remove k8s-keys"');
      const wrapper = declarationsOf(html, /^<div style="([^"]*)">/);
      expect(wrapper).toContain('white-space:nowrap');
      expect(wrapper).toContain('display:inline-flex');
      expect(html).not.toContain('Replace keys');
    }
  });

  it('offers no Edit on an aws, azure or gcp issuer', () => {
    for (const kind of ['aws', 'azure', 'gcp']) {
      const html = actions(issuer(kind, {}));
      expect(html, kind).not.toContain('Edit');
      expect(html, kind).toContain('aria-label="Remove k8s-keys"');
    }
  });
});

describe('IssuerRow', () => {
  const row = (i: WorkloadIssuer) =>
    renderToStaticMarkup(
      createElement('table', null, createElement('tbody', null, createElement(IssuerRow, { issuer: i, onEdit: () => {}, onRemove: () => {} }))),
    );

  it('keeps the name and the audience whole, so the long Trusts column wraps instead', () => {
    const html = row({ ...issuer('oidc', { issuerUrl: 'https://k8s.example.com' }), effectiveAudience: 'qod-keys.example.invalid' });
    expect(declarationsOf(html, /<td style="([^"]*)">k8s-keys<\/td>/)).toContain('white-space:nowrap');
    expect(declarationsOf(html, /<code style="([^"]*)">qod-keys\.example\.invalid<\/code>/)).toContain('white-space:nowrap');
    expect(html).toContain('<td class="actions"><div style="');
  });

  it('lets the Trusts text break anywhere, so a URL with no break point cannot widen the table past its card', () => {
    const html = row(issuer('oidc', { issuerUrl: 'https://k8s.example.com' }));
    expect(declarationsOf(html, /<code style="([^"]*)">https:\/\/k8s\.example\.com/)).toContain('overflow-wrap:anywhere');
  });

  it('keeps the Trusts column readable when a long audience takes the width', () => {
    const html = row(issuer('oidc', { issuerUrl: 'https://k8s.example.com' }));
    expect(declarationsOf(html, /<td style="([^"]*)"><code[^>]*>https:/)).toContain('min-width:10rem');
  });

  it("lets the no-audience warning wrap: it is not the audience's code", () => {
    const html = row({ ...issuer('aws', { regions: ['us-east-1'] }), effectiveAudience: null });
    expect(html).toMatch(/<div class="login-err">No audience: [^<]*<\/div>/);
    expect(html).not.toMatch(/white-space:nowrap[^>]*><div class="login-err"/);
  });
});

describe('IssuersTable', () => {
  it('scrolls inside its card when the kept-whole columns are wider than the card', () => {
    const html = renderToStaticMarkup(createElement(IssuersTable, { issuers: [issuer('oidc', { issuerUrl: 'https://k8s.example.com' })], onEdit: () => {}, onRemove: () => {} }));
    expect(declarationsOf(html, /^<div style="([^"]*)"><table>/)).toContain('overflow-x:auto');
    expect(html).toContain('<th style="text-align:left">Trusts</th>');
    expect(html).toContain('aria-label="Edit k8s-keys"');
  });
});

describe('IssuerEditFields', () => {
  it('labels the URL and the keys, 8 rows, each with its note', () => {
    const html = renderToStaticMarkup(
      createElement(IssuerEditFields, { edit: { issuerUrl: 'https://k8s.example.com', jwks: '' }, onChange: () => {} }),
    );
    expect(html).toMatch(/<label>Issuer URL<input[^>]*value="https:\/\/k8s.example.com"/);
    expect(html).toContain("only the host&#x27;s case and one trailing <code>/</code> may change");
    expect(html).toContain('another URL is another issuer, so add it instead');
    expect(html).toMatch(/<label>Signing keys<textarea[^>]*rows="8"/);
    expect(html).toContain("leave it empty to read the keys from the cluster&#x27;s discovery document");
  });
});

describe('CheckCommandText', () => {
  it('keeps each CLI flag whole', () => {
    const html = renderToStaticMarkup(createElement(CheckCommandText, { tenant: 'acme' }));
    for (const flag of ['--workload aws', '--workload gcp', '--workload oidc', '--token-file', '--workload azure', '--audience']) {
      expect(html, flag).toContain(`<span style="white-space:nowrap">${flag}`);
    }
    // No '--' outside a nowrap span, where a line could break after it.
    const outside = html.replace(/<span style="white-space:nowrap">[^<]*<\/span>/g, '');
    expect(outside).not.toContain('--');
    expect(html).toContain('qod tenant workload check acme');
  });
});
