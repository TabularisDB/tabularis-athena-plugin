import {defineSlot, usePluginRpc, usePluginToast} from '@tabularis/plugin-api';
import {useState} from 'react';
import {FullResultsButton} from './results';

const driver = 'amazon-athena';
const label = 'Clear schema cache';

function ClearCacheButton({connectionId, schema}: {connectionId: string; schema: string | null}) {
  const {call} = usePluginRpc(driver, connectionId);
  const {showInfo, showError} = usePluginToast();
  const [busy, setBusy] = useState(false);

  async function clearCache() {
    setBusy(true);
    let cleared = false;
    try {
      await call('athena_clear_cache', {});
      cleared = true;
      await call('athena_refresh_catalog', {schema});
    } catch {
      await showError(cleared
        ? 'Athena schema cache cleared, but discovery failed. Refresh the explorer to retry.'
        : 'Could not clear the local Athena schema cache.');
      return;
    } finally {
      setBusy(false);
    }
    await showInfo('Athena discovery finished. Refresh the explorer to show the updated metadata.');
  }

  return (
    <button type="button"
      className="inline-flex items-center gap-1.5 whitespace-nowrap rounded px-2 py-1 text-xs text-secondary hover:bg-surface-secondary hover:text-primary disabled:opacity-50"
      disabled={busy} onClick={() => void clearCache()}>
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
        strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <path d="M3 6h18M5 6l1 14h12l1-14M9 6V3h6v3M10 10v6m4-6v6" />
      </svg>
      {busy ? 'Refreshing Athena…' : label}
    </button>
  );
}

const slot = defineSlot('explorer.connection.actions', ({context}) => {
  if (context.driver !== driver || !context.connectionId) return null;
  return (
    <div key={context.connectionId} className="flex flex-wrap items-center gap-1">
      <FullResultsButton connectionId={context.connectionId} />
      <ClearCacheButton connectionId={context.connectionId} schema={context.schema} />
    </div>
  );
});

export default slot.component;
