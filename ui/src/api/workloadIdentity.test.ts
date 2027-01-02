import { describe, expect, it } from 'vitest';
import {
  EMPTY_ISSUER_FORM,
  audienceNote,
  azureAudienceNote,
  checkLine,
  entraTenantIdOf,
  issuerConfigText,
  issuerCreateRequest,
  issuerEditForm,
  issuerEditRequest,
  issuerFormReady,
  issuerPresets,
  issuerUrlOf,
  keySetOf,
  mappableUsers,
  mayCarryProofs,
  oidcIssuerUrlReady,
  parseKeySet,
  parseRegions,
  regionsOf,
  subjectHint,
} from './workloadIdentity';
import type { UserResponse, WorkloadDefaults, WorkloadIssuer } from './types';

const TID = '0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d';

const defaults: WorkloadDefaults = {
  enabled: true,
  audience: 'wh.example.com',
  awsRegions: ['us-east-1', 'eu-west-3'],
  presets: [{ name: 'corp-aws', kind: 'aws', config: { regions: ['us-east-1'] }, audience: null }],
  kinds: ['aws'],
};

describe('parseRegions', () => {
  it('splits on commas and spaces, trims, keeps each once', () => {
    expect(parseRegions(' us-east-1, eu-west-3  us-east-1,,')).toEqual(['us-east-1', 'eu-west-3']);
    expect(parseRegions('')).toEqual([]);
  });
});

describe('issuerPresets', () => {
  it('starts with the built-in kinds the server verifies, then the operator presets', () => {
    expect(issuerPresets(defaults)).toEqual([
      { label: 'AWS', form: { ...EMPTY_ISSUER_FORM, name: 'aws', kind: 'aws', regions: 'us-east-1, eu-west-3' } },
      { label: 'corp-aws', form: { ...EMPTY_ISSUER_FORM, name: 'corp-aws', kind: 'aws', regions: 'us-east-1' } },
    ]);
    const both = { ...defaults, kinds: ['aws', 'azure'], presets: [
      { name: 'corp-azure', kind: 'azure', config: { entraTenantId: TID }, audience: 'api://wh' },
    ] };
    expect(issuerPresets(both).map(p => p.label)).toEqual(['AWS', 'Azure', 'corp-azure']);
    expect(issuerPresets(both)[1].form).toEqual({ ...EMPTY_ISSUER_FORM, name: 'azure', kind: 'azure' });
    expect(issuerPresets(both)[2].form).toEqual({
      ...EMPTY_ISSUER_FORM, name: 'corp-azure', kind: 'azure', entraTenantId: TID, audience: 'api://wh',
    });
  });
  it('offers Google Cloud after Azure when the server verifies it', () => {
    const all = { ...defaults, kinds: ['aws', 'azure', 'gcp'], presets: [] };
    expect(issuerPresets(all).map(p => p.label)).toEqual(['AWS', 'Azure', 'Google Cloud']);
    expect(issuerPresets(all)[2].form).toEqual({ ...EMPTY_ISSUER_FORM, name: 'gcp', kind: 'gcp' });
  });
  it('reads no regions or tenant from a config without them', () => {
    expect(regionsOf({})).toEqual([]);
    expect(regionsOf({ regions: ['a', 3] })).toEqual(['a']);
    expect(entraTenantIdOf({})).toBe('');
    expect(entraTenantIdOf({ entraTenantId: 3 })).toBe('');
  });
});

describe('issuerCreateRequest', () => {
  it('trims, parses the regions and leaves out an empty audience', () => {
    expect(issuerCreateRequest('acme', { ...EMPTY_ISSUER_FORM, name: ' corp ', kind: 'aws', regions: 'us-east-1', audience: ' ' })).toEqual({
      tenant: 'acme', name: 'corp', kind: 'aws', config: { regions: ['us-east-1'] },
    });
    expect(issuerCreateRequest('acme', { ...EMPTY_ISSUER_FORM, name: 'c', kind: 'aws', regions: 'a', audience: 'x.example.com' }).audience)
      .toBe('x.example.com');
  });
  it('is ready with a name and a region', () => {
    expect(issuerFormReady(EMPTY_ISSUER_FORM)).toBe(false);
    expect(issuerFormReady({ ...EMPTY_ISSUER_FORM, name: 'c', regions: 'us-east-1' })).toBe(true);
  });
  it('sends an Azure issuer its tenant id, lowercase, and is ready only with a GUID', () => {
    const form = { ...EMPTY_ISSUER_FORM, name: 'corp', kind: 'azure', entraTenantId: ` ${TID.toUpperCase()} ` };
    expect(issuerCreateRequest('acme', form)).toEqual({
      tenant: 'acme', name: 'corp', kind: 'azure', config: { entraTenantId: TID },
    });
    expect(issuerFormReady(form)).toBe(true);
    expect(issuerFormReady({ ...form, entraTenantId: 'contoso.onmicrosoft.com' })).toBe(false);
    expect(issuerFormReady({ ...form, regions: 'us-east-1', entraTenantId: '' })).toBe(false);
  });
  it('sends a gcp issuer an empty config and is ready with a name alone', () => {
    const form = { ...EMPTY_ISSUER_FORM, name: ' corp-gcp ', kind: 'gcp', regions: 'us-east-1', entraTenantId: TID };
    expect(issuerCreateRequest('acme', form)).toEqual({ tenant: 'acme', name: 'corp-gcp', kind: 'gcp', config: {} });
    expect(issuerFormReady(form)).toBe(true);
    expect(issuerFormReady({ ...form, name: ' ' })).toBe(false);
  });
});

describe('notes', () => {
  const issuer: WorkloadIssuer = {
    name: 'corp', kind: 'aws', config: { regions: ['us-east-1'] }, issuerKey: 'aws:aws',
    audience: null, effectiveAudience: null, createdAt: 0, updatedAt: 0,
  };
  it('warns about an issuer no proof can reach', () => {
    expect(audienceNote(issuer)).toContain('QOD_WORKLOAD_AUDIENCE');
    expect(audienceNote({ ...issuer, effectiveAudience: 'wh.example.com' })).toBeNull();
  });
  it("names the deployment's audience a blank azure audience takes, and when it works", () => {
    expect(azureAudienceNote(defaults.audience)).toBe(
      "Left blank, the deployment's audience wh.example.com applies: that works only if it is the app's " +
        'Application ID URI or client id.',
    );
    expect(azureAudienceNote(null)).toBe('Required: the deployment sets no audience.');
    expect(azureAudienceNote(undefined)).toBe('Required: the deployment sets no audience.');
    expect(azureAudienceNote('')).toBe('Required: the deployment sets no audience.');
  });
  it('words a check', () => {
    expect(checkLine({ ok: true, user: 'alice', issuer: 'corp', subject: 'arn:x' })).toBe(
      'Signs in as alice through corp (arn:x).',
    );
    expect(checkLine({ ok: false, reason: 'no_mapping', explanation: 'No mapping names this identity.' }))
      .toBe('No mapping names this identity.');
    expect(checkLine({ ok: false, reason: 'no_mapping' })).toBe('Refused: no_mapping');
  });
  // Neutral: an outage is no refusal by the issuer, and no_mapping or user_disabled come after
  // the issuer accepted the token.
  it('names the issuer a failed check reached, when the answer carries one', () => {
    expect(checkLine({ ok: false, reason: 'wrong_audience', explanation: "the token's audience (aud) is not ...", issuer: 'k8s-keys' }))
      .toBe("Issuer k8s-keys: the token's audience (aud) is not ...");
    expect(checkLine({ ok: false, reason: 'keys_unavailable', issuer: 'k8s-disc' })).toBe('Issuer k8s-disc: keys_unavailable');
    expect(checkLine({ ok: false, reason: 'no_mapping', explanation: 'no mapping for this identity', issuer: 'k8s-keys' }))
      .toBe('Issuer k8s-keys: no mapping for this identity');
    expect(checkLine({ ok: false, reason: 'unknown_issuer', explanation: 'the tenant has no issuer', issuer: null }))
      .toBe('the tenant has no issuer');
  });
  it('shows what each kind trusts', () => {
    expect(issuerConfigText(issuer)).toBe('us-east-1');
    expect(issuerConfigText({ ...issuer, kind: 'azure', config: { entraTenantId: TID }, issuerKey: `azure:${TID}` }))
      .toBe(`Entra tenant ${TID}`);
    expect(issuerConfigText({ ...issuer, kind: 'gcp', config: {}, issuerKey: 'gcp' }))
      .toBe('Google-signed ID tokens');
  });
});

const KEYS = { keys: [{ kty: 'RSA', kid: 'k1', n: 'AQAB', e: 'AQAB' }] };

describe('Kubernetes issuers', () => {
  it('offers the Kubernetes presets when the server verifies oidc, each with how to find its URL', () => {
    const all = { ...defaults, kinds: ['aws', 'azure', 'gcp', 'oidc'], presets: [] };
    expect(issuerPresets(all).map(p => p.label)).toEqual([
      'AWS', 'Azure', 'Google Cloud',
      'Kubernetes: Amazon EKS', 'Kubernetes: Google GKE', 'Kubernetes: Azure AKS', 'Kubernetes: another cluster',
    ]);
    const eks = issuerPresets(all)[3];
    expect(eks.form).toEqual({ ...EMPTY_ISSUER_FORM, name: 'eks', kind: 'oidc' });
    expect(eks.note).toContain('aws eks describe-cluster');
    expect(issuerPresets(all)[5].note).toContain('trailing /');
    expect(issuerPresets(all)[6].note).toContain('kubectl get --raw /openid/v1/jwks');
    expect(issuerPresets(defaults).some(p => p.form.kind === 'oidc')).toBe(false);
  });
  it("fills an operator's oidc preset with its URL and keys", () => {
    const withPreset = { ...defaults, kinds: ['oidc'], presets: [
      { name: 'corp-k8s', kind: 'oidc', config: { issuerUrl: 'https://k8s.example.com', jwks: KEYS }, audience: null },
    ] };
    const form = issuerPresets(withPreset).find(p => p.label === 'corp-k8s')!.form;
    expect(form.issuerUrl).toBe('https://k8s.example.com');
    expect(JSON.parse(form.jwks)).toEqual(KEYS);
  });
  it('is ready with an https URL and either no keys or a key set', () => {
    const form = { ...EMPTY_ISSUER_FORM, name: 'k8s', kind: 'oidc', issuerUrl: ' https://k8s.example.com/ ' };
    expect(issuerFormReady(form)).toBe(true);
    expect(issuerFormReady({ ...form, jwks: JSON.stringify(KEYS) })).toBe(true);
    expect(issuerFormReady({ ...form, jwks: '[1]' })).toBe(false);
    expect(issuerFormReady({ ...form, issuerUrl: 'http://k8s.example.com' })).toBe(false);
    expect(oidcIssuerUrlReady('https://k8s.example.com/x?y=1')).toBe(false);
    expect(oidcIssuerUrlReady('https://u@k8s.example.com')).toBe(false);
    expect(oidcIssuerUrlReady('https://')).toBe(false);
    expect(parseKeySet('{"keys": []}')).toEqual({ keys: [] });
    expect(parseKeySet('{"x": 1}')).toBeNull();
  });
  it('sends the URL trimmed, and the keys only when given', () => {
    const form = { ...EMPTY_ISSUER_FORM, name: ' k8s ', kind: 'oidc', issuerUrl: ' https://k8s.example.com/ ' };
    expect(issuerCreateRequest('acme', form)).toEqual({
      tenant: 'acme', name: 'k8s', kind: 'oidc', config: { issuerUrl: 'https://k8s.example.com/' },
    });
    expect(issuerCreateRequest('acme', { ...form, jwks: JSON.stringify(KEYS) }).config).toEqual({
      issuerUrl: 'https://k8s.example.com/', jwks: KEYS,
    });
  });
  it('shows where an issuer reads its keys', () => {
    const issuer: WorkloadIssuer = {
      name: 'k8s', kind: 'oidc', config: { issuerUrl: 'https://k8s.example.com' }, issuerKey: 'oidc:https://k8s.example.com',
      audience: null, effectiveAudience: 'wh.example.com', createdAt: 0, updatedAt: 0,
    };
    expect(issuerConfigText(issuer)).toBe('https://k8s.example.com (keys from its discovery document)');
    const holder = { ...issuer, config: { issuerUrl: 'https://k8s.example.com', jwks: KEYS } };
    expect(issuerConfigText(holder)).toBe('https://k8s.example.com (1 stored key)');
    expect(issuerUrlOf(holder.config)).toBe('https://k8s.example.com');
    expect(keySetOf(issuer.config)).toBeNull();
    expect(keySetOf(holder.config)).toEqual(KEYS.keys);
  });
  it('opens the edit of an issuer on its stored URL and keys, pretty-printed, or none', () => {
    const disc: WorkloadIssuer = {
      name: 'k8s', kind: 'oidc', config: { issuerUrl: 'https://K8s.example.com/' }, issuerKey: 'oidc:https://k8s.example.com',
      audience: 'aud.example.com', effectiveAudience: 'aud.example.com', createdAt: 0, updatedAt: 0,
    };
    expect(issuerEditForm(disc)).toEqual({ issuerUrl: 'https://K8s.example.com/', jwks: '' });
    expect(issuerEditForm({ ...disc, config: { ...disc.config, jwks: KEYS } })).toEqual({
      issuerUrl: 'https://K8s.example.com/', jwks: JSON.stringify(KEYS, null, 2),
    });
  });
  it('sends an edit only when it is ready and changes something, its URL trimmed, its keys only when given', () => {
    const stored: WorkloadIssuer = {
      name: 'k8s', kind: 'oidc', config: { issuerUrl: 'https://K8s.example.com/', jwks: KEYS },
      issuerKey: 'oidc:https://k8s.example.com', audience: 'aud.example.com', effectiveAudience: 'aud.example.com',
      createdAt: 0, updatedAt: 0,
    };
    const opened = issuerEditForm(stored);
    // Unchanged: nothing to save, whatever the spaces around the URL.
    expect(issuerEditRequest('acme', stored, opened)).toBeNull();
    expect(issuerEditRequest('acme', stored, { ...opened, issuerUrl: ' https://K8s.example.com/ ' })).toBeNull();
    // The host's case and the trailing '/': the keys go along, the audience is left out (kept).
    expect(issuerEditRequest('acme', stored, { ...opened, issuerUrl: ' https://k8s.example.com ' })).toEqual({
      tenant: 'acme', name: 'k8s', config: { issuerUrl: 'https://k8s.example.com', jwks: KEYS },
    });
    // Keys emptied: the issuer goes back to its discovery document.
    expect(issuerEditRequest('acme', stored, { ...opened, jwks: '  ' })).toEqual({
      tenant: 'acme', name: 'k8s', config: { issuerUrl: 'https://K8s.example.com/' },
    });
    // Other keys.
    const other = { keys: [{ kty: 'RSA', kid: 'k9', n: 'AQAB', e: 'AQAB' }] };
    expect(issuerEditRequest('acme', stored, { ...opened, jwks: JSON.stringify(other) })).toEqual({
      tenant: 'acme', name: 'k8s', config: { issuerUrl: 'https://K8s.example.com/', jwks: other },
    });
    // The same keys printed compact are the same keys.
    expect(issuerEditRequest('acme', stored, { ...opened, jwks: JSON.stringify(KEYS) })).toBeNull();
    // Not ready: a URL that cannot be an issuer's, keys that are no key set.
    expect(issuerEditRequest('acme', stored, { ...opened, issuerUrl: 'http://k8s.example.com' })).toBeNull();
    expect(issuerEditRequest('acme', stored, { ...opened, issuerUrl: '' })).toBeNull();
    expect(issuerEditRequest('acme', stored, { ...opened, jwks: 'not json' })).toBeNull();
    expect(issuerEditRequest('acme', stored, { ...opened, jwks: '[1]' })).toBeNull();
    // A discovery issuer given keys.
    const disc = { ...stored, config: { issuerUrl: 'https://K8s.example.com/' } };
    expect(issuerEditRequest('acme', disc, issuerEditForm(disc))).toBeNull();
    expect(issuerEditRequest('acme', disc, { ...issuerEditForm(disc), jwks: JSON.stringify(KEYS) })).toEqual({
      tenant: 'acme', name: 'k8s', config: { issuerUrl: 'https://K8s.example.com/', jwks: KEYS },
    });
  });
  it('hints a service account subject', () => {
    const issuer: WorkloadIssuer = {
      name: 'k8s', kind: 'oidc', config: { issuerUrl: 'https://k8s.example.com' }, issuerKey: 'oidc:https://k8s.example.com',
      audience: null, effectiveAudience: null, createdAt: 0, updatedAt: 0,
    };
    expect(subjectHint(issuer)?.example).toBe('system:serviceaccount:<namespace>:<name>');
    expect(subjectHint(issuer)?.where).toContain("The token's sub, exactly");
  });
});

describe('mappableUsers', () => {
  const user = (id: string, tenant: string | null, username: string): UserResponse => ({
    id, tenant, username, kind: 'user', enabled: true, roles: [], groups: [], poolGrants: [],
  });
  it('keeps every tenant row and no tenant-less row', () => {
    const rows = [user('1', 'acme', 'ann'), user('2', 'acme', 'alice'), user('3', null, 'admin')];
    expect(mappableUsers(rows).map(u => u.username)).toEqual(['ann', 'alice']);
  });
});

describe('subjectHint', () => {
  const aws: WorkloadIssuer = {
    name: 'corp', kind: 'aws', config: { regions: ['cn-north-1'] }, issuerKey: 'aws:aws-cn',
    audience: null, effectiveAudience: null, createdAt: 0, updatedAt: 0,
  };
  it('names where each kind finds its subject', () => {
    expect(subjectHint(aws)?.example).toBe('arn:aws-cn:iam::<account>:role/<name>');
    expect(subjectHint({ ...aws, kind: 'azure', issuerKey: `azure:${TID}` })?.where)
      .toContain('az identity show --name <identity> --resource-group <group> --query principalId -o tsv');
    expect(subjectHint({ ...aws, kind: 'azure', issuerKey: `azure:${TID}` })?.where)
      .toContain('az ad sp show --id <app id> --query id -o tsv');
    expect(subjectHint({ ...aws, kind: 'azure', issuerKey: `azure:${TID}` })?.where)
      .not.toContain('az identity show --query');
    expect(subjectHint({ ...aws, kind: 'ldap' })).toBeNull();
    expect(subjectHint(undefined)).toBeNull();
  });
  it("names a role ARN in the issuer's own partition, and a placeholder for a key naming none", () => {
    expect(subjectHint({ ...aws, issuerKey: 'aws:aws' })?.example).toBe('arn:aws:iam::<account>:role/<name>');
    expect(subjectHint({ ...aws, issuerKey: 'aws:aws-us-gov' })?.example).toBe('arn:aws-us-gov:iam::<account>:role/<name>');
    expect(subjectHint({ ...aws, issuerKey: 'other' })?.example).toBe('arn:<partition>:iam::<account>:role/<name>');
    expect(subjectHint(aws)?.where).toBe('The role ARN, or the Arn that aws sts get-caller-identity prints on the workload');
    expect(subjectHint({ ...aws, kind: 'azure', issuerKey: `azure:${TID}` })?.example).toBe('<object id, a GUID>');
  });
  it('says its example once: the hint is shown as "<where>, for example <example>."', () => {
    for (const kind of ['aws', 'azure', 'gcp', 'oidc']) {
      const hint = subjectHint({ ...aws, kind });
      expect(hint, kind).not.toBeNull();
      expect(hint!.where, kind).not.toContain(hint!.example);
    }
  });
  it("names a service account's unique id for gcp, never its email", () => {
    const hint = subjectHint({ ...aws, kind: 'gcp', config: {}, issuerKey: 'gcp' });
    expect(hint?.example).toBe('<unique id, 21 digits>');
    expect(hint?.where).toContain("gcloud iam service-accounts describe <email> --format='value(uniqueId)'");
    expect(hint?.where).toContain('never its email');
  });
});

describe('mayCarryProofs', () => {
  it('allows HTTPS, and plain HTTP to this host only', () => {
    for (const href of [
      'https://manager.example.com/ui/t/acme/workload-identities',
      'http://localhost:20900/ui/',
      'http://127.0.0.1:20900/ui/',
      'http://127.8.9.10/ui/',
      'http://[::1]:20900/ui/',
    ]) {
      expect(mayCarryProofs(href), href).toBe(true);
    }
  });

  it('refuses plain HTTP off this host, other schemes and what does not parse', () => {
    for (const href of [
      'http://manager.example.com:20900/ui/',
      'http://10.0.0.5:20900/ui/',
      'http://0.0.0.0:20900/ui/',
      'http://localhost.example.com/ui/',
      'http://127.0.0.1.example.com/ui/',
      'http://[::ffff:10.0.0.5]/ui/',
      'file:///tmp/index.html',
      'not a url',
    ]) {
      expect(mayCarryProofs(href), href).toBe(false);
    }
  });
});
