import {defineSlot, usePluginAccount} from '@tabularis/plugin-api';
import {useEffect, useId, useState} from 'react';

const queryFields = [
  ['region', 'AWS region', 'eu-west-1'],
  ['workgroup', 'Workgroup', 'analytics'],
  ['catalog', 'Data catalog', 'AwsDataCatalog'],
  ['database', 'Database', 'default'],
] as const;

const credentialFields = [
  ['access_key_id', 'Access key ID'],
  ['secret_access_key', 'Secret access key'],
  ['session_token', 'Session token'],
] as const;

const styles = `
  .athena-connection {
    display: grid;
    margin: 0;
    border: 1px solid var(--border-default, #8791a3);
    border-radius: var(--radius-lg, .75rem);
    background: var(--surface-primary, transparent);
    color: var(--text-primary, CanvasText);
  }
  .athena-connection__profile,
  .athena-connection__context {
    padding: .875rem 1rem 1rem;
  }
  .athena-connection__profile {
    display: grid;
    gap: .875rem;
    border-bottom: 1px solid var(--border-default, #8791a3);
  }
  .athena-connection__context,
  .athena-connection__credentials {
    display: grid;
    gap: .875rem 1rem;
  }
  .athena-connection__context {
    grid-template-columns: repeat(auto-fit, minmax(min(100%, 12rem), 1fr));
  }
  .athena-connection__credentials {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .athena-connection__field {
    display: grid;
    min-width: 0;
    align-content: start;
    gap: .375rem;
  }
  .athena-connection label,
  .athena-connection legend {
    font-size: .8125rem;
    line-height: 1.25rem;
    font-weight: 600;
  }
  .athena-connection__authentication {
    min-width: 0;
    margin: 0;
    padding: 0;
    border: 0;
  }
  .athena-connection__authentication legend {
    margin-bottom: .375rem;
    padding: 0;
  }
  .athena-connection__mode-switch {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 4px;
    padding: 4px;
    border: 1px solid var(--border-strong, #8791a3);
    border-radius: var(--radius-md, .5rem);
    background: var(--bg-base, Canvas);
  }
  label.athena-connection__mode {
    display: grid;
    position: relative;
    font-weight: 500;
    text-align: center;
  }
  .athena-connection__mode input {
    position: absolute;
    width: 1px;
    height: 1px;
    opacity: 0;
  }
  .athena-connection__mode span {
    display: grid;
    place-items: center;
    padding: 6px 10px;
    border-radius: 4px;
    color: var(--text-muted, GrayText);
    cursor: pointer;
  }
  .athena-connection__mode input:checked + span {
    background: var(--surface-secondary, SelectedItem);
    color: var(--text-primary, SelectedItemText);
  }
  .athena-connection__mode input:focus-visible + span {
    outline: 2px solid var(--border-focus, Highlight);
    outline-offset: 1px;
  }
  .athena-connection__mode input:disabled + span {
    color: var(--text-disabled, GrayText);
    cursor: not-allowed;
  }
  .athena-connection__hint,
  .athena-connection__optional {
    color: var(--text-secondary, CanvasText);
    font-size: .75rem;
    font-weight: 400;
    line-height: 1.125rem;
  }
  .athena-connection__optional { margin-inline-start: .45rem; }
  .athena-connection__hint { margin: 0; }
  .athena-connection__advanced {
    grid-column: 1 / -1;
    font-size: .8125rem;
  }
  .athena-connection__advanced summary {
    cursor: pointer;
    width: fit-content;
  }
  .athena-connection__advanced .athena-connection__field {
    max-width: 20rem;
    margin-top: .5rem;
  }
  .athena-connection__token { grid-column: 1 / -1; }
  .athena-connection__clear-token {
    justify-self: start;
    padding: 0;
    border: 0;
    background: none;
    color: var(--text-accent, LinkText);
    cursor: pointer;
    font: inherit;
    font-size: .75rem;
    text-decoration: underline;
  }
  .athena-connection__workgroups {
    display: grid;
    gap: .375rem;
  }
  .athena-connection__workgroups button {
    justify-self: start;
    padding: .25rem .5rem;
    border: 1px solid var(--border-default, #8791a3);
    border-radius: var(--radius-md, .5rem);
    color: inherit;
    cursor: pointer;
    font: inherit;
    font-size: .75rem;
  }
  .athena-connection__workgroups button:disabled {
    opacity: .6;
    cursor: wait;
  }
  .athena-connection__field input,
  .athena-connection__field select {
    box-sizing: border-box;
    width: 100%;
    min-width: 0;
    padding: .5rem .625rem;
    border: 1px solid var(--border-strong, #8791a3);
    border-radius: var(--radius-md, .5rem);
    background: var(--surface-secondary, Field);
    color: inherit;
    font: inherit;
    font-size: .875rem;
    line-height: 1.25rem;
  }
  .athena-connection__field input::placeholder {
    color: var(--text-muted, GrayText);
    opacity: 1;
  }
  .athena-connection__field input:focus,
  .athena-connection__field select:focus {
    border-color: var(--border-focus, Highlight);
    outline: 2px solid var(--border-focus, Highlight);
    outline-offset: 1px;
  }
`;

function WorkgroupDiscovery({profile, region, onSelect}: {
  profile: string; region: string; onSelect: (name: string) => void;
}) {
  const {prepare} = usePluginAccount('amazon-athena');
  const [workgroups, setWorkgroups] = useState<string[]>([]);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('');

  async function loadWorkgroups() {
    setBusy(true);
    setWorkgroups([]);
    setNotice('');
    try {
      const groups = await prepare<string[]>('athena_list_workgroups', {profile, region});
      setWorkgroups(groups);
      if (!groups.length) setNotice('No enabled workgroups found in this region.');
    } catch {
      setNotice('Could not list workgroups. Check the AWS profile and athena:ListWorkGroups permission, or enter the name manually.');
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="athena-connection__workgroups">
      <button type="button" disabled={busy} onClick={() => void loadWorkgroups()}>
        {busy ? 'Listing workgroups…' : 'List workgroups'}
      </button>
      {workgroups.length > 0 && (
        <select aria-label="Available workgroups" value="" onChange={event => {
          if (event.target.value) onSelect(event.target.value);
        }}>
          <option value="">Select a workgroup</option>
          {workgroups.map(name => <option key={name}>{name}</option>)}
        </select>
      )}
      {notice && <p role="status" className="athena-connection__hint">{notice}</p>}
    </div>
  );
}

const slot = defineSlot('connection-modal.extra_fields', ({context}) => {
  const id = useId();
  const {
    credentialFieldsHidden, setCredentialFieldsHidden, extra, setExtraField,
    secretFields, setSecretField,
  } = context;
  const usesAccessKeys = extra.aws_identity === 'access_keys';
  const profile = extra.profile?.trim();
  const region = extra.region?.trim();

  useEffect(() => {
    if (!credentialFieldsHidden) {
      setCredentialFieldsHidden(true);
    }
  }, [credentialFieldsHidden, setCredentialFieldsHidden]);

  return (
    <section aria-label="Amazon Athena connection" className="athena-connection">
      <style>{styles}</style>
      <div className="athena-connection__profile">
        <fieldset className="athena-connection__authentication">
          <legend>Authentication</legend>
          <div className="athena-connection__mode-switch">
            <label className="athena-connection__mode">
              <input type="radio" name={`${id}-identity`} value="profile" checked={!usesAccessKeys}
                onChange={() => setExtraField('aws_identity', 'profile')} />
              <span>Identity Center (SSO)</span>
            </label>
            <label className="athena-connection__mode">
              <input type="radio" name={`${id}-identity`} value="access_keys" checked={usesAccessKeys}
                disabled={!setSecretField} onChange={() => setExtraField('aws_identity', 'access_keys')} />
              <span>IAM access keys</span>
            </label>
          </div>
        </fieldset>
        {!usesAccessKeys && (
          <div className="athena-connection__field">
            <label htmlFor={`${id}-profile`}>AWS profile</label>
            <input id={`${id}-profile`} aria-describedby={`${id}-profile-hint`}
              autoComplete="off" autoCapitalize="none" spellCheck={false}
              required value={extra.profile ?? ''}
              onChange={event => setExtraField('profile', event.target.value)} />
            <p id={`${id}-profile-hint`} className="athena-connection__hint">
              For SSO, sign in with <code>aws sso login --profile &lt;name&gt;</code> first.
            </p>
          </div>
        )}
        {usesAccessKeys && !setSecretField && (
          <p role="alert" className="athena-connection__hint">
            Access keys require a Tabularis host with plugin keychain support.
          </p>
        )}
        {usesAccessKeys && setSecretField && (
          <>
            <div className="athena-connection__credentials">
              {credentialFields.map(([key, label]) => {
                const secret = secretFields?.[key];
                const stored = Boolean(secret?.hasStoredValue && !secret.dirty);
                const isToken = key === 'session_token';
                return (
                  <div key={key} className={isToken
                    ? 'athena-connection__field athena-connection__token'
                    : 'athena-connection__field'}>
                    <label htmlFor={`${id}-${key}`}>{label}</label>
                    <input id={`${id}-${key}`} type="password" autoComplete="off"
                      autoCapitalize="none" spellCheck={false}
                      required={!isToken && !stored} aria-describedby={`${id}-keys-hint`}
                      placeholder={stored ? 'Stored in keychain' : isToken ? 'Required for STS' : undefined}
                      value={secret?.value ?? ''}
                      onChange={event => setSecretField(key, event.target.value.trim())} />
                    {isToken && stored && (
                      <button type="button" className="athena-connection__clear-token"
                        onClick={() => setSecretField(key, '')}>
                        Remove saved session token
                      </button>
                    )}
                  </div>
                );
              })}
            </div>
            <p id={`${id}-keys-hint`} className="athena-connection__hint">
              Tabularis stores credentials in the system keychain when you save.
            </p>
          </>
        )}
      </div>
      <div className="athena-connection__context">
        {queryFields.map(([key, label, placeholder]) => (
          <div className="athena-connection__field" key={key}>
            <label htmlFor={`${id}-${key}`}>
              {label}
              {key === 'catalog' && (
                <span aria-hidden="true" className="athena-connection__optional">Optional</span>
              )}
            </label>
            <input id={`${id}-${key}`} autoComplete="off" autoCapitalize="none" spellCheck={false}
              required={key !== 'catalog'} placeholder={placeholder} value={extra[key] ?? ''}
              onChange={event => setExtraField(key, event.target.value)} />
            {key === 'workgroup' && !usesAccessKeys && profile && region && (
              <WorkgroupDiscovery key={JSON.stringify([profile, region])} profile={profile} region={region}
                onSelect={name => setExtraField('workgroup', name)} />
            )}
          </div>
        ))}
        <details className="athena-connection__advanced">
          <summary>Advanced</summary>
          <div className="athena-connection__field">
            <label htmlFor={`${id}-cache`}>Schema cache retention (minutes)</label>
            <input id={`${id}-cache`} type="number" min="0" step="any"
              placeholder="Use plugin setting" aria-describedby={`${id}-cache-hint`}
              value={extra.schema_cache_minutes ?? ''}
              onChange={event => setExtraField('schema_cache_minutes', event.target.value)} />
            <p id={`${id}-cache-hint`} className="athena-connection__hint">
              Leave empty to inherit. Enter 0 to disable caching for this connection.
            </p>
          </div>
        </details>
      </div>
    </section>
  );
});

export default slot.component;
