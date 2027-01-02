import type {
  UserResponse,
  WorkloadCheckResponse,
  WorkloadDefaults,
  WorkloadIssuer,
  WorkloadIssuerCreateRequest,
  WorkloadIssuerUpdateRequest,
} from './types';

/** What the Add issuer dialog holds: the regions as typed (aws), the Entra tenant id (azure), the
  * issuer URL and the pasted key set (oidc); a gcp issuer holds none. */
export interface IssuerForm {
  name: string;
  kind: string;
  regions: string;
  entraTenantId: string;
  issuerUrl: string;
  jwks: string;
  audience: string;
}

export const EMPTY_ISSUER_FORM: IssuerForm = {
  name: '', kind: 'aws', regions: '', entraTenantId: '', issuerUrl: '', jwks: '', audience: '',
};

/** A form the Add issuer dialog can start from, with what to know to fill it. */
export interface IssuerPreset {
  label: string;
  form: IssuerForm;
  note?: string;
}

const GUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** Regions typed as a list: commas or spaces between them, each trimmed, none twice. */
export function parseRegions(text: string): string[] {
  const out: string[] = [];
  for (const part of text.split(/[\s,]+/)) {
    const region = part.trim();
    if (region && !out.includes(region)) out.push(region);
  }
  return out;
}

/** The string regions of an issuer's or a preset's config. */
export function regionsOf(config: Record<string, unknown>): string[] {
  const regions = config.regions;
  return Array.isArray(regions) ? regions.filter((r): r is string => typeof r === 'string') : [];
}

/** The Entra tenant id of an azure issuer's or preset's config, else ''. */
export function entraTenantIdOf(config: Record<string, unknown>): string {
  return typeof config.entraTenantId === 'string' ? config.entraTenantId : '';
}

/** The URL of an oidc issuer's or preset's config, else ''. */
export function issuerUrlOf(config: Record<string, unknown>): string {
  return typeof config.issuerUrl === 'string' ? config.issuerUrl : '';
}

/** The keys an oidc issuer's config holds, or null when it reads them from its discovery document. */
export function keySetOf(config: Record<string, unknown>): unknown[] | null {
  const jwks = config.jwks;
  if (jwks === null || typeof jwks !== 'object' || Array.isArray(jwks)) return null;
  const keys = (jwks as Record<string, unknown>).keys;
  return Array.isArray(keys) ? keys : null;
}

/** Pasted text as a key set, an object with a keys array, else null. The server checks the keys. */
export function parseKeySet(text: string): Record<string, unknown> | null {
  try {
    const value: unknown = JSON.parse(text);
    if (value === null || typeof value !== 'object' || Array.isArray(value)) return null;
    return Array.isArray((value as Record<string, unknown>).keys) ? (value as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

/** Whether `url` can be an oidc issuer URL: https, a host, no user, query or fragment. The server's
  * WorkloadRules.oidcIssuerKey decides; this only keeps the Add button off. */
export function oidcIssuerUrlReady(url: string): boolean {
  if (!url.startsWith('https://') || /[\s?#@]/.test(url)) return false;
  try {
    return new URL(url).hostname !== '';
  } catch {
    return false;
  }
}

const KUBERNETES_PRESETS: IssuerPreset[] = [
  {
    label: 'Kubernetes: Amazon EKS',
    form: { ...EMPTY_ISSUER_FORM, name: 'eks', kind: 'oidc' },
    note:
      "The cluster's issuer URL, https://oidc.eks.<region>.amazonaws.com/id/<id>: aws eks describe-cluster " +
      '--name <cluster> --query cluster.identity.oidc.issuer --output text. Its keys are read from its discovery document.',
  },
  {
    label: 'Kubernetes: Google GKE',
    form: { ...EMPTY_ISSUER_FORM, name: 'gke', kind: 'oidc' },
    note:
      "The cluster's issuer URL, https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>: " +
      'kubectl get --raw /.well-known/openid-configuration prints it as issuer. Its keys are read from its discovery document.',
  },
  {
    label: 'Kubernetes: Azure AKS',
    form: { ...EMPTY_ISSUER_FORM, name: 'aks', kind: 'oidc' },
    note:
      "The cluster's OIDC issuer URL, its trailing / included (az aks update --enable-oidc-issuer turns it on): " +
      'az aks show --name <cluster> --resource-group <group> --query oidcIssuerProfile.issuerUrl -o tsv. ' +
      'Its keys are read from its discovery document.',
  },
  {
    label: 'Kubernetes: another cluster',
    form: { ...EMPTY_ISSUER_FORM, name: 'k8s', kind: 'oidc' },
    note:
      'For a cluster whose discovery document the manager cannot reach over HTTPS: the issuer kubectl get --raw ' +
      '/.well-known/openid-configuration prints, and the keys kubectl get --raw /openid/v1/jwks prints, pasted below. ' +
      'When the cluster rotates its signing key, edit the issuer to give it the new keys.',
  },
];

/** The forms the Add issuer dialog can start from: one per built-in kind the server verifies
  * (AWS on the deployment's regions, Azure, Google Cloud, then Kubernetes clusters for oidc), then
  * each of the operator's presets (QOD's `workloadIdentity.presets`). */
export function issuerPresets(defaults: WorkloadDefaults): IssuerPreset[] {
  const builtins: IssuerPreset[] = [
    { label: 'AWS', form: { ...EMPTY_ISSUER_FORM, name: 'aws', regions: defaults.awsRegions.join(', ') } },
    { label: 'Azure', form: { ...EMPTY_ISSUER_FORM, name: 'azure', kind: 'azure' } },
    { label: 'Google Cloud', form: { ...EMPTY_ISSUER_FORM, name: 'gcp', kind: 'gcp' } },
    ...KUBERNETES_PRESETS,
  ].filter(p => defaults.kinds.includes(p.form.kind));
  return [
    ...builtins,
    ...defaults.presets.map(p => ({
      label: p.name,
      form: {
        name: p.name,
        kind: p.kind,
        regions: regionsOf(p.config).join(', '),
        entraTenantId: entraTenantIdOf(p.config),
        issuerUrl: issuerUrlOf(p.config),
        jwks: p.config.jwks === undefined ? '' : JSON.stringify(p.config.jwks, null, 2),
        audience: p.audience ?? '',
      },
    })),
  ];
}

export function issuerFormReady(form: IssuerForm): boolean {
  if (form.name.trim() === '') return false;
  if (form.kind === 'gcp') return true;
  if (form.kind === 'azure') return GUID.test(form.entraTenantId.trim().toLowerCase());
  if (form.kind === 'oidc') {
    return oidcIssuerUrlReady(form.issuerUrl.trim()) && (form.jwks.trim() === '' || parseKeySet(form.jwks) !== null);
  }
  return parseRegions(form.regions).length > 0;
}

function issuerConfig(form: IssuerForm): Record<string, unknown> {
  if (form.kind === 'gcp') return {};
  if (form.kind === 'azure') return { entraTenantId: form.entraTenantId.trim().toLowerCase() };
  if (form.kind === 'oidc') {
    const jwks = form.jwks.trim() === '' ? null : parseKeySet(form.jwks);
    return { issuerUrl: form.issuerUrl.trim(), ...(jwks ? { jwks } : {}) };
  }
  return { regions: parseRegions(form.regions) };
}

/** The create request for `form`; an empty audience is left out (the deployment's applies). */
export function issuerCreateRequest(tenant: string, form: IssuerForm): WorkloadIssuerCreateRequest {
  const audience = form.audience.trim();
  return {
    tenant,
    name: form.name.trim(),
    kind: form.kind,
    config: issuerConfig(form),
    ...(audience ? { audience } : {}),
  };
}

/** What an issuer trusts, for its table row. */
export function issuerConfigText(issuer: WorkloadIssuer): string {
  if (issuer.kind === 'aws') return regionsOf(issuer.config).join(', ');
  if (issuer.kind === 'azure') return `Entra tenant ${entraTenantIdOf(issuer.config)}`;
  if (issuer.kind === 'gcp') return 'Google-signed ID tokens';
  if (issuer.kind === 'oidc') {
    const keys = keySetOf(issuer.config);
    const where = keys ? `${keys.length} stored key${keys.length === 1 ? '' : 's'}` : 'keys from its discovery document';
    return `${issuerUrlOf(issuer.config)} (${where})`;
  }
  return JSON.stringify(issuer.config);
}

/** What the Edit dialog of an oidc issuer holds: its URL and its key set, as typed. */
export interface IssuerEdit {
  issuerUrl: string;
  jwks: string;
}

/** The Edit dialog of `issuer` as it opens: the stored URL, and the stored key set pretty-printed,
  * or no text when the issuer reads its keys from its discovery document. */
export function issuerEditForm(issuer: WorkloadIssuer): IssuerEdit {
  const keys = keySetOf(issuer.config);
  return { issuerUrl: issuerUrlOf(issuer.config), jwks: keys ? JSON.stringify({ keys }, null, 2) : '' };
}

/** The update an Edit of `issuer` sends: its URL trimmed, and its keys, left out when the text is
  * empty (the issuer then reads its discovery document). No audience: the server keeps the stored
  * one. Null while the URL cannot be an issuer's, the text is no key set, or nothing differs from
  * what is stored. The server decides the rest: a URL whose issuer key differs (anything but the
  * host's case and one trailing '/') is `issuer_key_fixed`. */
export function issuerEditRequest(tenant: string, issuer: WorkloadIssuer, edit: IssuerEdit): WorkloadIssuerUpdateRequest | null {
  const issuerUrl = edit.issuerUrl.trim();
  const jwks = edit.jwks.trim() === '' ? null : parseKeySet(edit.jwks);
  if (!oidcIssuerUrlReady(issuerUrl) || (edit.jwks.trim() !== '' && jwks === null)) return null;
  const storedKeys = keySetOf(issuer.config);
  const sameKeys = JSON.stringify(jwks) === JSON.stringify(storedKeys ? { keys: storedKeys } : null);
  if (issuerUrl === issuerUrlOf(issuer.config) && sameKeys) return null;
  return { tenant, name: issuer.name, config: { issuerUrl, ...(jwks ? { jwks } : {}) } };
}

/** The users a mapping may name, from the `?tenant=<id>`-scoped `/api/user/list`. What holds a
  * mapping to the tenant's own user is the server: `createWorkloadMapping` accepts only a user of
  * the tenant. A row with no tenant (a superuser or staff) is never offered. */
export function mappableUsers(users: UserResponse[]): UserResponse[] {
  return users.filter(u => u.tenant != null);
}

/** Where a mapping of an issuer's kind finds its subject, with an example of it. */
export interface SubjectHint {
  example: string;
  where: string;
}

/** For an aws issuer, a role ARN in the issuer's own partition (its key is `aws:<partition>`);
  * for an azure issuer, the identity's object id; for a gcp issuer, the service account's unique id;
  * for an oidc issuer, the token's sub; null for another kind or no issuer. */
export function subjectHint(issuer: WorkloadIssuer | undefined): SubjectHint | null {
  if (issuer?.kind === 'aws') {
    const partition = (issuer.issuerKey.startsWith('aws:') ? issuer.issuerKey.slice('aws:'.length) : '') || '<partition>';
    return {
      example: `arn:${partition}:iam::<account>:role/<name>`,
      where: 'The role ARN, or the Arn that aws sts get-caller-identity prints on the workload',
    };
  }
  if (issuer?.kind === 'azure') {
    return {
      example: '<object id, a GUID>',
      where:
        'The object (principal) id of the managed identity or service principal, not an application (client) id ' +
        '(user-assigned: az identity show --name <identity> --resource-group <group> --query principalId -o tsv; ' +
        'system-assigned, from its resource, for example az vm identity show --name <vm> --resource-group <group> ' +
        '--query principalId -o tsv; service principal: az ad sp show --id <app id> --query id -o tsv)',
    };
  }
  if (issuer?.kind === 'gcp') {
    return {
      example: '<unique id, 21 digits>',
      where:
        "The service account's unique id, never its email (an email can name another account once the first is " +
        "deleted): gcloud iam service-accounts describe <email> --format='value(uniqueId)'",
    };
  }
  if (issuer?.kind === 'oidc') {
    return {
      example: 'system:serviceaccount:<namespace>:<name>',
      where: "The token's sub, exactly as signed: for a Kubernetes service account",
    };
  }
  return null;
}

/** What a blank audience means for a new azure issuer: the deployment's audience (the REST
  * defaults' `audience`), which an Entra token carries only when it is the app's Application ID
  * URI or client id. */
export function azureAudienceNote(deploymentAudience: string | null | undefined): string {
  return deploymentAudience
    ? `Left blank, the deployment's audience ${deploymentAudience} applies: that works only if it is the app's Application ID URI or client id.`
    : 'Required: the deployment sets no audience.';
}

/** A warning for an issuer no proof can sign in through, else null. */
export function audienceNote(issuer: WorkloadIssuer): string | null {
  return issuer.effectiveAudience
    ? null
    : 'No audience: set one on the issuer or QOD_WORKLOAD_AUDIENCE on the manager, else every sign-in through it is refused.';
}

/** One line saying what a checked proof resolves to, or why it is refused, naming the issuer it
  * reached when the answer carries one. The prefix is neutral: an outage is no refusal by the
  * issuer, and no_mapping or user_disabled come after it accepted the token. The explanation is
  * the server's, as the CLI prints it. */
export function checkLine(r: WorkloadCheckResponse): string {
  if (r.ok) return `Signs in as ${r.user} through ${r.issuer} (${r.subject}).`;
  if (r.issuer) return `Issuer ${r.issuer}: ${r.explanation ?? r.reason ?? 'unknown reason'}`;
  return r.explanation ?? `Refused: ${r.reason ?? 'unknown reason'}`;
}

/** Whether a console at `href` may send a proof: over HTTPS, or over plain HTTP to this host only
 *  (`localhost`, 127.0.0.0/8, ::1), whose traffic never reaches a network. A proof signs in as its
 *  user until it expires. The CLI's `may_carry_proofs` (cli/src/qod_cli/workload.py) applies the
 *  same rule. */
export function mayCarryProofs(href: string): boolean {
  let url: URL;
  try {
    url = new URL(href);
  } catch {
    return false;
  }
  if (url.protocol === 'https:') return url.hostname !== '';
  if (url.protocol !== 'http:') return false;
  const host = url.hostname;
  if (host === 'localhost' || host === '[::1]') return true;
  // The URL parser writes an IPv4 host as four decimal numbers; a name never matches.
  const octets = host.split('.');
  return octets.length === 4 && octets[0] === '127' && octets.every(o => /^\d{1,3}$/.test(o) && Number(o) <= 255);
}
