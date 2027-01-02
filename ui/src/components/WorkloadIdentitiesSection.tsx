import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../api/client';
import type { UserResponse, WorkloadCheckResponse, WorkloadDefaults, WorkloadIssuer, WorkloadMapping } from '../api/types';
import {
  audienceNote,
  azureAudienceNote,
  checkLine,
  issuerConfigText,
  issuerCreateRequest,
  issuerEditForm,
  issuerEditRequest,
  issuerFormReady,
  issuerPresets,
  mappableUsers,
  mayCarryProofs,
  subjectHint,
  type IssuerEdit,
  type IssuerForm,
  type IssuerPreset,
} from '../api/workloadIdentity';
import { DeleteIcon } from './Icons';
import { Modal } from './Modal';

/** The issuer form's fields that depend on its kind: the Entra tenant for azure, the regions for
  * aws, for gcp, whose config is empty, a note, and for oidc the issuer URL, the preset's `note` on
  * where to find it, and the optional key set. */
export function IssuerKindFields({ form, onChange, note }: { form: IssuerForm; onChange: (form: IssuerForm) => void; note?: string }) {
  return (
    <>
      {form.kind === 'azure' && (
        <label>
          Entra tenant id
          <input
            value={form.entraTenantId}
            onChange={ev => onChange({ ...form, entraTenantId: ev.target.value })}
            placeholder="the directory (tenant) id, a GUID"
          />
        </label>
      )}
      {form.kind === 'aws' && (
        <label>
          Regions
          <input value={form.regions} onChange={ev => onChange({ ...form, regions: ev.target.value })} placeholder="us-east-1, eu-west-3" />
        </label>
      )}
      {form.kind === 'gcp' && (
        <p className="subtle">
          A Google Cloud issuer accepts ID tokens Google signs for the issuer's audience; map each service
          account by its unique id. A tenant holds one.
        </p>
      )}
      {form.kind === 'oidc' && (
        <>
          <label>
            Issuer URL
            <input
              value={form.issuerUrl}
              onChange={ev => onChange({ ...form, issuerUrl: ev.target.value })}
              placeholder="https://..., exactly the iss of its tokens"
            />
          </label>
          {/* A preset's note quotes a URL with no break opportunity: let it wrap anywhere. */}
          {note && <p className="subtle" style={{ overflowWrap: 'anywhere' }}>{note}</p>}
          <label>
            Signing keys (optional)
            <textarea
              value={form.jwks}
              onChange={ev => onChange({ ...form, jwks: ev.target.value })}
              rows={8}
              placeholder='{"keys": [...]}'
              spellCheck={false}
            />
          </label>
          <p className="subtle">
            Left empty, the keys are read from the issuer's discovery document, which the manager must reach over
            HTTPS with a certificate it trusts. Each pod mounts a projected token for this issuer's audience
            (serviceAccountToken.audience); map each service account as
            system:serviceaccount:&lt;namespace&gt;:&lt;name&gt;.
          </p>
        </>
      )}
    </>
  );
}

const nowrap = { whiteSpace: 'nowrap' } as const;

/** An issuer row's actions, on one line: Edit for an oidc issuer (its URL and keys; the other kinds
  * have nothing to edit here), then remove. */
export function IssuerRowActions({ issuer, onEdit, onRemove }: { issuer: WorkloadIssuer; onEdit: () => void; onRemove: () => void }) {
  return (
    <div style={{ display: 'inline-flex', gap: '.5rem', alignItems: 'center', whiteSpace: 'nowrap' }}>
      {issuer.kind === 'oidc' && (
        <button type="button" className="secondary" style={{ padding: '.35rem .75rem' }} aria-label={`Edit ${issuer.name}`} onClick={onEdit}>
          Edit
        </button>
      )}
      <button type="button" className="icon-btn" title="Remove" aria-label={`Remove ${issuer.name}`} onClick={onRemove}>
        <DeleteIcon />
      </button>
    </div>
  );
}

/** One row of the issuers table. The name and the audience stay whole (they hold `-` and `.`, where
  * a browser may break), so the long Trusts column is the one that wraps, anywhere, as a URL may
  * hold no break point at all; it keeps a minimum width so that a long audience does not squeeze
  * it to a letter per line. The no-audience warning is prose and wraps. */
export function IssuerRow({ issuer, onEdit, onRemove }: { issuer: WorkloadIssuer; onEdit: () => void; onRemove: () => void }) {
  const note = audienceNote(issuer);
  return (
    <tr>
      <td style={nowrap}>{issuer.name}</td>
      <td>{issuer.kind}</td>
      <td style={{ minWidth: '10rem' }}><code style={{ overflowWrap: 'anywhere' }}>{issuerConfigText(issuer)}</code></td>
      <td>
        {issuer.effectiveAudience ? <code style={nowrap}>{issuer.effectiveAudience}</code> : null}
        {note && <div className="login-err">{note}</div>}
      </td>
      <td className="actions">
        <IssuerRowActions issuer={issuer} onEdit={onEdit} onRemove={onRemove} />
      </td>
    </tr>
  );
}

/** The fields of an oidc issuer's Edit: its URL, of which only the host's case and one trailing
  * '/' may change (the server refuses any other change, `issuer_key_fixed`), and its key set. */
export function IssuerEditFields({ edit, onChange }: { edit: IssuerEdit; onChange: (edit: IssuerEdit) => void }) {
  return (
    <>
      <label>
        Issuer URL
        <input value={edit.issuerUrl} onChange={ev => onChange({ ...edit, issuerUrl: ev.target.value })} spellCheck={false} autoFocus />
      </label>
      <p className="subtle">
        Exactly the iss of its tokens: only the host's case and one trailing <code>/</code> may change; another URL
        is another issuer, so add it instead.
      </p>
      <label>
        Signing keys
        <textarea
          value={edit.jwks}
          onChange={ev => onChange({ ...edit, jwks: ev.target.value })}
          rows={8}
          placeholder='{"keys": [...]}'
          spellCheck={false}
        />
      </label>
      <p className="subtle">
        The cluster's current key set (kubectl get --raw /openid/v1/jwks): tokens signed with a key it no longer
        holds stop signing in. Or leave it empty to read the keys from the cluster's discovery document.
      </p>
    </>
  );
}

/** The issuers table. When the columns kept whole are wider than the card (a long audience on a
  * narrow window), it scrolls inside the card rather than pushing the page sideways. */
export function IssuersTable({ issuers, onEdit, onRemove }: {
  issuers: WorkloadIssuer[];
  onEdit: (issuer: WorkloadIssuer) => void;
  onRemove: (issuer: WorkloadIssuer) => void;
}) {
  return (
    <div style={{ overflowX: 'auto' }}>
      <table>
        <thead>
          <tr>
            <th style={{ textAlign: 'left' }}>Name</th>
            <th style={{ textAlign: 'left' }}>Kind</th>
            <th style={{ textAlign: 'left' }}>Trusts</th>
            <th style={{ textAlign: 'left' }}>Audience</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {issuers.map(i => (
            <IssuerRow key={i.name} issuer={i} onEdit={() => onEdit(i)} onRemove={() => onRemove(i)} />
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** What the check card says, with each CLI flag kept whole: a line breaks after a hyphen, which
  * would leave a flag's `--` at a line's end. */
export function CheckCommandText({ tenant }: { tenant: string }) {
  return (
    <p className="subtle">
      Paste a proof (the <code>Bearer qod_wi_v1_...</code> value a workload sends, which{' '}
      <code>qod_cli.workload.authorization</code> makes) to see which user it signs in as, or why it is refused.
      Nothing opens and the proof is not kept. On the workload itself,{' '}
      <code>qod tenant workload check {tenant} <span style={nowrap}>--workload aws</span></code> (or{' '}
      <code><span style={nowrap}>--workload gcp</span></code> where a service account's credentials are,{' '}
      <code><span style={nowrap}>--workload oidc</span> <span style={nowrap}>--token-file &lt;the projected token&gt;</span></code>{' '}
      in a pod, or{' '}
      <code><span style={nowrap}>--workload azure</span> <span style={nowrap}>--audience &lt;the issuer's audience&gt;</span></code>{' '}
      for an Azure workload) checks one without pasting it.
    </p>
  );
}

/** Workload identities of one tenant (`/t/:tenant/workload-identities`): the cloud accounts it
  * trusts (issuers), which cloud identity signs in as which tenant user (mappings), and a check
  * that says what a proof resolves to. A workload then connects over ADBC with no password
  * (examples/python/WORKLOAD_IDENTITY.md). */
export function WorkloadIdentitiesSection({ tenant }: { tenant: string }) {
  const [issuers, setIssuers] = useState<WorkloadIssuer[] | null>(null);
  const [defaults, setDefaults] = useState<WorkloadDefaults | null>(null);
  const [mappings, setMappings] = useState<WorkloadMapping[] | null>(null);
  const [users, setUsers] = useState<UserResponse[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [issuerForm, setIssuerForm] = useState<IssuerForm | null>(null);
  const [issuerNote, setIssuerNote] = useState<string | undefined>(undefined);
  const [editForm, setEditForm] = useState<{ issuer: WorkloadIssuer; edit: IssuerEdit } | null>(null);
  const [mappingForm, setMappingForm] = useState<{ issuer: string; subject: string; user: string } | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  // The proof signs in until it expires: it lives in this state only, goes out in the check's
  // request body only, and the field is cleared once the check answers.
  const [proof, setProof] = useState('');
  const [checking, setChecking] = useState(false);
  const [checked, setChecked] = useState<WorkloadCheckResponse | null>(null);
  const [checkError, setCheckError] = useState<string | null>(null);
  // A console on plain HTTP off this host would send a pasted proof across the network in the
  // clear: the card then takes none.
  const proofsTravelSafely = mayCarryProofs(window.location.href);

  const reload = useCallback(async () => {
    try {
      const [is, ms, us] = await Promise.all([
        api.listWorkloadIssuers(tenant),
        api.listWorkloadMappings(tenant),
        api.listUsers(tenant),
      ]);
      setIssuers(is.issuers);
      setDefaults(is.defaults);
      setMappings(ms.mappings);
      setUsers(mappableUsers(us.users));
      setError(null);
    } catch (e) {
      setError(errorMessage(e));
    }
  }, [tenant]);

  useEffect(() => { void reload(); }, [reload]);

  function closeForms() {
    setIssuerForm(null);
    setIssuerNote(undefined);
    setMappingForm(null);
    setEditForm(null);
    setFormError(null);
  }

  // Each form starts with no refusal: an earlier one was about another form or another preset.
  function startIssuer(p: IssuerPreset) {
    setIssuerForm(p.form);
    setIssuerNote(p.note);
    setFormError(null);
  }

  function startEdit(i: WorkloadIssuer) {
    setEditForm({ issuer: i, edit: issuerEditForm(i) });
    setFormError(null);
  }

  function startMapping(first: WorkloadIssuer) {
    setMappingForm({ issuer: first.name, subject: '', user: users[0]?.username ?? '' });
    setFormError(null);
  }

  async function addIssuer(ev: React.FormEvent) {
    ev.preventDefault();
    // An unreadable key set would be sent as none: the issuer would read discovery instead.
    if (!issuerForm || !issuerFormReady(issuerForm)) return;
    try {
      await api.createWorkloadIssuer(issuerCreateRequest(tenant, issuerForm));
      closeForms();
      await reload();
    } catch (e) {
      setFormError(errorMessage(e));
    }
  }

  async function saveEdit(ev: React.FormEvent) {
    ev.preventDefault();
    if (!editForm) return;
    const request = issuerEditRequest(tenant, editForm.issuer, editForm.edit);
    if (!request) return;
    try {
      await api.updateWorkloadIssuer(request);
      closeForms();
      await reload();
    } catch (e) {
      setFormError(errorMessage(e));
    }
  }

  async function removeIssuer(i: WorkloadIssuer) {
    if (!window.confirm(`Remove ${i.name} and every mapping under it? Their sessions end at their next statement.`)) return;
    try {
      await api.deleteWorkloadIssuer(tenant, i.name);
      await reload();
    } catch (e) {
      setError(errorMessage(e));
    }
  }

  async function addMapping(ev: React.FormEvent) {
    ev.preventDefault();
    if (!mappingForm) return;
    try {
      await api.createWorkloadMapping({ tenant, ...mappingForm, subject: mappingForm.subject.trim() });
      closeForms();
      await reload();
    } catch (e) {
      setFormError(errorMessage(e));
    }
  }

  async function removeMapping(m: WorkloadMapping) {
    if (!window.confirm(`Remove the mapping of ${m.subject}? Its sessions end at their next statement.`)) return;
    try {
      await api.deleteWorkloadMapping(tenant, m.issuer, m.subject);
      await reload();
    } catch (e) {
      setError(errorMessage(e));
    }
  }

  async function check(ev: React.FormEvent) {
    ev.preventDefault();
    if (checking || !proofsTravelSafely) return;
    // An earlier answer or error describes another proof: never leave it beside this one's.
    setChecked(null);
    setCheckError(null);
    setChecking(true);
    try {
      setChecked(await api.checkWorkloadProof(tenant, proof.trim()));
    } catch (e) {
      setCheckError(errorMessage(e));
    } finally {
      // The field stays disabled while the check runs, so this never erases a newly typed proof.
      setProof('');
      setChecking(false);
    }
  }

  const hint = mappingForm ? subjectHint(issuers?.find(i => i.name === mappingForm.issuer)) : null;

  return (
    <>
      {defaults && !defaults.enabled && (
        <div className="login-err">
          Workload identity is off on this deployment (QOD_WORKLOAD_IDENTITY_ENABLED=false): no proof signs in.
        </div>
      )}
      {error && <div className="login-err">Error: {error}</div>}

      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.5rem' }}>
          <div className="card-title" style={{ margin: 0 }}>Issuers</div>
          {defaults && !issuerForm && (
            <button onClick={() => startIssuer(issuerPresets(defaults)[0])}>Add issuer</button>
          )}
        </div>
        <p className="subtle">
          The cloud accounts this tenant trusts: for AWS, the regions whose STS may vouch for a caller; for Azure, the
          Entra tenant whose tokens it accepts; for Google Cloud, Google-signed ID tokens, the mappings naming which
          service accounts sign in; for Kubernetes (or any OIDC issuer), a cluster's service account issuer.
        </p>
        {issuers === null
          ? <div className="loading">Loading...</div>
          : issuers.length === 0
            ? <p className="subtle">No issuer.</p>
            : <IssuersTable issuers={issuers} onEdit={startEdit} onRemove={i => { void removeIssuer(i); }} />}
      </div>

      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.5rem' }}>
          <div className="card-title" style={{ margin: 0 }}>Mappings</div>
          {issuers && issuers.length > 0 && !mappingForm && (
            <button onClick={() => startMapping(issuers[0])}>Add mapping</button>
          )}
        </div>
        <p className="subtle">Which cloud identity signs in as which user. The user's roles and pool grants apply as for a password sign-in.</p>
        {mappings === null
          ? <div className="loading">Loading...</div>
          : mappings.length === 0
            ? <p className="subtle">No mapping.</p>
            : (
              <table>
                <thead>
                  <tr>
                    <th style={{ textAlign: 'left' }}>Issuer</th>
                    <th style={{ textAlign: 'left' }}>Identity</th>
                    <th style={{ textAlign: 'left' }}>User</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {mappings.map(m => (
                    <tr key={m.id}>
                      <td>{m.issuer}</td>
                      <td><code>{m.subject}</code></td>
                      <td>{m.user}</td>
                      <td>
                        <button className="icon-btn" title="Remove" aria-label={`Remove ${m.subject}`} onClick={() => { void removeMapping(m); }}>
                          <DeleteIcon />
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
      </div>

      <div className="card">
        <div className="card-title">Check a proof</div>
        <CheckCommandText tenant={tenant} />
        {!proofsTravelSafely && (
          <div className="login-err">
            This console is open over plain HTTP: a proof pasted here would cross the network in the clear, and it
            signs in as its user until it expires. Open the console over HTTPS to check a proof here, or run the{' '}
            <code>qod</code> command above with an <code>https://</code> manager URL.
          </div>
        )}
        {proofsTravelSafely && (
          <form onSubmit={check}>
            <textarea
              value={proof}
              onChange={ev => setProof(ev.target.value)}
              rows={3}
              placeholder="qod_wi_v1_aws_... or qod_wi_v1_jwt_..."
              autoComplete="off"
              spellCheck={false}
              disabled={checking}
            />
            <div className="row" style={{ gap: 8, marginTop: '0.5rem' }}>
              <button type="submit" disabled={checking || proof.trim() === ''}>{checking ? 'Checking...' : 'Check'}</button>
            </div>
          </form>
        )}
        {checked && <p className={checked.ok ? 'subtle' : 'login-err'}>{checkLine(checked)}</p>}
        {checkError && <div className="login-err">Error: {checkError}</div>}
      </div>

      {issuerForm && defaults && (
        <Modal maxWidth={560} scrollBackdrop onClose={closeForms}>
          <div className="card-title">Add an issuer</div>
          <form onSubmit={addIssuer}>
            <label>
              Start from
              <select onChange={ev => startIssuer(issuerPresets(defaults)[Number(ev.target.value)])}>
                {issuerPresets(defaults).map((p, n) => <option key={n} value={n}>{p.label}</option>)}
              </select>
            </label>
            <label>
              Name
              <input value={issuerForm.name} onChange={ev => setIssuerForm({ ...issuerForm, name: ev.target.value })} autoFocus />
            </label>
            <IssuerKindFields form={issuerForm} onChange={setIssuerForm} note={issuerNote} />
            <label>
              Audience
              <input
                value={issuerForm.audience}
                onChange={ev => setIssuerForm({ ...issuerForm, audience: ev.target.value })}
                placeholder={
                  issuerForm.kind === 'azure'
                    ? 'the App ID URI (api://...) or client id of the app registration'
                    : (defaults.audience ?? 'required: the deployment sets none')
                }
              />
            </label>
            {issuerForm.kind === 'azure' && <p className="subtle">{azureAudienceNote(defaults.audience)}</p>}
            {formError && <div className="login-err">Error: {formError}</div>}
            <div className="row" style={{ gap: 8, marginTop: '1rem', justifyContent: 'flex-end' }}>
              <button type="button" className="cancel-button" style={{ minWidth: '7rem' }} onClick={closeForms}>Cancel</button>
              <button type="submit" style={{ minWidth: '7rem' }} disabled={!issuerFormReady(issuerForm)}>Add</button>
            </div>
          </form>
        </Modal>
      )}

      {mappingForm && issuers && (
        <Modal maxWidth={560} scrollBackdrop onClose={closeForms}>
          <div className="card-title">Add a mapping</div>
          <form onSubmit={addMapping}>
            <label>
              Issuer
              <select value={mappingForm.issuer} onChange={ev => setMappingForm({ ...mappingForm, issuer: ev.target.value })}>
                {issuers.map(i => <option key={i.name} value={i.name}>{i.name}</option>)}
              </select>
            </label>
            <label>
              Identity
              <input value={mappingForm.subject} onChange={ev => setMappingForm({ ...mappingForm, subject: ev.target.value })} autoFocus />
            </label>
            {hint && (
              <p className="subtle">
                {hint.where}, for example <code>{hint.example}</code>.
              </p>
            )}
            {users.length === 0
              ? <p className="subtle">No user in this tenant.</p>
              : (
                <label>
                  User
                  <select value={mappingForm.user} onChange={ev => setMappingForm({ ...mappingForm, user: ev.target.value })}>
                    {users.map(u => <option key={u.id} value={u.username}>{u.username}</option>)}
                  </select>
                </label>
              )}
            {formError && <div className="login-err">Error: {formError}</div>}
            <div className="row" style={{ gap: 8, marginTop: '1rem', justifyContent: 'flex-end' }}>
              <button type="button" className="cancel-button" style={{ minWidth: '7rem' }} onClick={closeForms}>Cancel</button>
              <button type="submit" style={{ minWidth: '7rem' }} disabled={!mappingForm.subject.trim() || !mappingForm.user}>Add</button>
            </div>
          </form>
        </Modal>
      )}

      {editForm && (
        <Modal maxWidth={560} scrollBackdrop onClose={closeForms}>
          <div className="card-title">Edit issuer {editForm.issuer.name}</div>
          <form onSubmit={saveEdit}>
            <IssuerEditFields edit={editForm.edit} onChange={edit => setEditForm({ ...editForm, edit })} />
            {formError && <div className="login-err">Error: {formError}</div>}
            <div className="row" style={{ gap: 8, marginTop: '1rem', justifyContent: 'flex-end' }}>
              <button type="button" className="cancel-button" style={{ minWidth: '7rem' }} onClick={closeForms}>Cancel</button>
              <button type="submit" style={{ minWidth: '7rem' }} disabled={issuerEditRequest(tenant, editForm.issuer, editForm.edit) === null}>
                Save
              </button>
            </div>
          </form>
        </Modal>
      )}
    </>
  );
}
