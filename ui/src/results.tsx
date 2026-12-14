import {defineSlot, PluginDataGrid, saveFile, usePluginRpc, usePluginWorkspace} from '@tabularis/plugin-api';
import {useEffect, useRef, useState} from 'react';

const driver = 'amazon-athena';
const workspaceId = 'athena-full-results';
const title = 'Athena full results';
const button = 'rounded border border-default px-2 py-1 text-xs text-secondary hover:bg-surface-secondary disabled:opacity-50';
const maxFileBytes = 64 * 1024 * 1024;
type Call = ReturnType<typeof usePluginRpc>['call'];
type Token = string | null;
type Result = {id: string; database: string; completed_at_ms: number};
type Page = {columns: string[]; rows: (string | null)[][]; next_token: Token};

function readPage(call: Call, id: string, token: Token) {
  return call<Page>('athena_result_page', {execution_id: id, next_token: token});
}

function csvLine(values: (string | null)[]) {
  return values.map(value => {
    const text = value ?? '';
    return /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text;
  }).join(',') + '\r\n';
}

async function prepareCsv(call: Call, id: string, signal: AbortSignal, progress: (rows: number) => void) {
  const encoder = new TextEncoder();
  const chunks: BlobPart[] = [];
  const seen = new Set<string>();
  let token: Token = null;
  let bytes = 0;
  let rows = 0;
  do {
    signal.throwIfAborted();
    const page = await readPage(call, id, token);
    signal.throwIfAborted();
    const text = (token === null ? csvLine(page.columns) : '') + page.rows.map(csvLine).join('');
    const chunk = encoder.encode(text);
    bytes += chunk.byteLength;
    if (bytes > maxFileBytes) throw new Error('The complete CSV exceeds the Tabularis plugin file limit of 64 MiB.');
    chunks.push(chunk);
    rows += page.rows.length;
    progress(rows);
    token = page.next_token;
    if (token) {
      if (seen.has(token)) throw new Error('Athena returned a repeated result page token.');
      seen.add(token);
    }
  } while (token);
  return new Blob(chunks, {type: 'text/csv'});
}

function ResultView({connectionId, result, call}: {connectionId: string; result: Result; call: Call}) {
  const [trail, setTrail] = useState<Token[]>([null]);
  const [view, setView] = useState<Page>();
  const [pageError, setPageError] = useState('');
  const [exportError, setExportError] = useState('');
  const [rows, setRows] = useState(0);
  const [file, setFile] = useState<Blob>();
  const [exporting, setExporting] = useState(false);
  const [saving, setSaving] = useState(false);
  const exportRequest = useRef<AbortController | null>(null);
  const token = trail[trail.length - 1];
  const next = view?.next_token;
  const repeated = !!next && trail.includes(next);

  useEffect(() => {
    let active = true;
    setView(undefined);
    setPageError('');
    void readPage(call, result.id, token).then(
      page => { if (active) setView(page); },
      error => { if (active) setPageError(String(error)); },
    );
    return () => { active = false; };
  }, [call, result.id, token]);

  useEffect(() => () => exportRequest.current?.abort(), []);

  async function prepare() {
    const request = new AbortController();
    exportRequest.current = request;
    setRows(0);
    setExportError('');
    setExporting(true);
    try {
      setFile(await prepareCsv(call, result.id, request.signal, setRows));
    } catch (error) {
      if (!request.signal.aborted) setExportError(String(error));
    } finally {
      setExporting(false);
      exportRequest.current = null;
    }
  }

  async function save() {
    if (!file) return;
    setSaving(true);
    setExportError('');
    try {
      await saveFile({data: file, suggestedName: `athena-${result.id}.csv`, mimeType: 'text/csv'});
    } catch (error) {
      setExportError(String(error));
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="flex flex-col gap-3">
      {pageError && <p role="alert">{pageError}</p>}
      {view
        ? <PluginDataGrid connectionId={connectionId} columns={view.columns} rows={view.rows} label="Athena result rows" />
        : !pageError && <p role="status">Loading result page…</p>}
      <div className="flex flex-wrap items-center gap-2">
        <button type="button" className={button} disabled={trail.length === 1}
          onClick={() => setTrail(trail.slice(0, -1))}>Previous</button>
        <span className="text-xs">Page {trail.length}</span>
        <button type="button" className={button} disabled={!next || repeated}
          onClick={() => { if (next && !repeated) setTrail([...trail, next]); }}>Next</button>
      </div>
      {repeated && <p role="alert">Athena returned a repeated result page token.</p>}
      <div className="flex flex-wrap items-center gap-2">
        {file
          ? <button type="button" className={button} disabled={saving} onClick={() => void save()}>Save CSV</button>
          : <button type="button" className={button} disabled={exporting}
            onClick={() => void prepare()}>Prepare full CSV</button>}
        {exporting && <button type="button" className={button}
          onClick={() => exportRequest.current?.abort()}>Cancel export</button>}
        {(exporting || file) && (
          <span role="status" className="text-xs">
            {exporting ? `Preparing CSV · ${rows} rows` : `CSV ready · ${rows} rows`}
          </span>
        )}
      </div>
      {exportError && <p role="alert">{exportError}</p>}
    </div>
  );
}

function ResultsPanel({connectionId}: {connectionId: string}) {
  const {call} = usePluginRpc(driver, connectionId);
  const [results, setResults] = useState<Result[]>();
  const [selectedId, setSelectedId] = useState('');
  const [error, setError] = useState('');
  const [refresh, setRefresh] = useState(0);
  useEffect(() => {
    let active = true;
    setError('');
    void call<Result[]>('athena_recent_results').then(
      results => {
        if (!active) return;
        setResults(results);
        setSelectedId(previous => results.some(result => result.id === previous)
          ? previous
          : results.length === 1 ? results[0].id : '');
      },
      error => { if (active) setError(String(error)); },
    );
    return () => { active = false; };
  }, [call, refresh]);

  const selected = results?.find(result => result.id === selectedId);
  return (
    <div className="flex flex-col gap-3 p-4 text-sm">
      <div className="flex flex-wrap items-end gap-2">
        {results && results.length > 0 && (
          <label className="flex flex-col gap-1">
            Recent execution
            <select className="rounded border border-default bg-surface-secondary p-2 text-sm"
              value={selectedId} onChange={event => setSelectedId(event.target.value)}>
              <option value="">Select an Athena execution</option>
              {results.map(result => (
                <option key={result.id} value={result.id}>
                  {new Date(result.completed_at_ms).toLocaleTimeString()} · {result.database} · {result.id.slice(0, 8)}
                </option>
              ))}
            </select>
          </label>
        )}
        <button type="button" className={button} onClick={() => setRefresh(previous => previous + 1)}>
          Refresh results
        </button>
      </div>
      {error && <p role="alert">{error}</p>}
      {!results && !error && <p role="status">Loading recent Athena results…</p>}
      {results?.length === 0 && (
        <p>Run a query in a SQL tab for this connection, then return here and click Refresh results.</p>
      )}
      {selected && <ResultView key={selected.id} connectionId={connectionId} result={selected} call={call} />}
    </div>
  );
}

export function FullResultsButton({connectionId}: {connectionId: string}) {
  const {openWorkspace} = usePluginWorkspace(driver);
  return (
    <button type="button" className={button} onClick={() => openWorkspace({
      id: workspaceId, title, connectionId,
    })}>
      {title}
    </button>
  );
}

const workspace = defineSlot('editor.workspace.content', ({context}) => {
  if (context.driver !== driver || context.workspaceId !== workspaceId || !context.connectionId) return null;
  return <ResultsPanel key={context.connectionId} connectionId={context.connectionId} />;
});

export default workspace.component;
