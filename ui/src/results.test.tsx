// @vitest-environment jsdom
import {cleanup, fireEvent, render, screen, waitFor} from '@testing-library/react';
import {afterEach, expect, it, vi} from 'vitest';

const mocks = vi.hoisted(() => ({call: vi.fn(), openWorkspace: vi.fn(), save: vi.fn()}));
vi.mock('@tabularis/plugin-api', () => ({
  defineSlot: (_name: string, component: unknown) => ({component}),
  PluginDataGrid: ({rows}: {rows: unknown[][]}) => <div data-testid="result-grid">{JSON.stringify(rows)}</div>,
  saveFile: mocks.save,
  usePluginWorkspace: () => ({openWorkspace: mocks.openWorkspace}),
  usePluginRpc: () => ({call: mocks.call}),
}));

import ResultsWorkspace, {FullResultsButton} from './results';

afterEach(() => {
  cleanup();
  vi.resetAllMocks();
});

function openWorkspace() {
  render(<FullResultsButton connectionId="connection" />);
  fireEvent.click(screen.getByRole('button', {name: 'Athena full results'}));
  const [workspace] = mocks.openWorkspace.mock.calls[0];
  expect(workspace).toEqual({id: 'athena-full-results', title: 'Athena full results', connectionId: 'connection'});
  render(<ResultsWorkspace pluginId="amazon-athena" context={{
    pluginId: 'amazon-athena', driver: 'amazon-athena', workspaceId: workspace.id,
    connectionId: workspace.connectionId, schema: null,
  }} />);
}

async function openResult() {
  openWorkspace();
  await waitFor(() => expect((screen.getByLabelText('Recent execution') as HTMLSelectElement).value).toBe('job-42'));
}

function readBlob(blob: Blob): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result));
    reader.onerror = reject;
    reader.readAsText(blob);
  });
}

it('pages an existing execution and prepares CSV from every page before the save gesture', async () => {
  mocks.call.mockImplementation(async (method: string, args?: {next_token?: string; execution_id?: string}) => {
    if (method === 'athena_recent_results') return [{id: 'job-42', database: 'sales', completed_at_ms: 0}];
    expect(method).toBe('athena_result_page');
    expect(args?.execution_id).toBe('job-42');
    return args?.next_token
      ? {columns: ['id', 'name'], rows: [['2', null], ['3', 'two\nlines']], next_token: null}
      : {columns: ['id', 'name'], rows: [['1', 'A, "B"']], next_token: 'next'};
  });
  mocks.save.mockResolvedValue(true);
  await openResult();
  expect((await screen.findByTestId('result-grid')).textContent).toContain('A,');
  fireEvent.click(screen.getByRole('button', {name: 'Next'}));
  await waitFor(() => expect(screen.getByTestId('result-grid').textContent).toContain('two'));
  fireEvent.click(screen.getByRole('button', {name: 'Previous'}));
  await waitFor(() => expect(screen.getByTestId('result-grid').textContent).toContain('A,'));
  fireEvent.click(screen.getByRole('button', {name: 'Prepare full CSV'}));
  const save = await screen.findByRole('button', {name: 'Save CSV'});
  expect(mocks.save).not.toHaveBeenCalled();
  fireEvent.click(save);
  const [{data, suggestedName}] = mocks.save.mock.calls[0];
  expect(suggestedName).toBe('athena-job-42.csv');
  expect(await readBlob(data)).toBe('id,name\r\n1,"A, ""B"""\r\n2,\r\n3,"two\nlines"\r\n');
});

it('does not make a partial CSV available if reading a later page fails', async () => {
  mocks.call.mockImplementation(async (method: string, args?: {next_token?: string}) => {
    if (method === 'athena_recent_results') return [{id: 'job-42', database: 'sales', completed_at_ms: 0}];
    if (args?.next_token) throw new Error('Result expired');
    return {columns: ['id'], rows: [['1']], next_token: 'next'};
  });
  await openResult();
  fireEvent.click(screen.getByRole('button', {name: 'Prepare full CSV'}));
  expect((await screen.findByRole('alert')).textContent).toContain('Result expired');
  expect(screen.queryByRole('button', {name: 'Save CSV'})).toBeNull();
  expect(mocks.save).not.toHaveBeenCalled();
});

it('exports more than the editor snapshot limit', async () => {
  mocks.call.mockImplementation(async (method: string, args?: {next_token?: string}) => {
    if (method === 'athena_recent_results') return [{id: 'job-42', database: 'sales', completed_at_ms: 0}];
    const page = Number(args?.next_token ?? 0);
    return {
      columns: ['id'],
      rows: Array.from({length: 200}, (_, index) => [String(page * 200 + index + 1)]),
      next_token: page === 5 ? null : String(page + 1),
    };
  });
  mocks.save.mockResolvedValue(true);
  await openResult();
  fireEvent.click(screen.getByRole('button', {name: 'Prepare full CSV'}));
  fireEvent.click(await screen.findByRole('button', {name: 'Save CSV'}));
  const csv = await readBlob(mocks.save.mock.calls[0][0].data);
  expect(csv.trimEnd().split('\r\n')).toEqual([
    'id', ...Array.from({length: 1200}, (_, index) => String(index + 1)),
  ]);
});

it('refreshes an empty workspace after the user runs a query in another tab', async () => {
  const result = [{id: 'job-42', database: 'sales', completed_at_ms: 0}];
  mocks.call.mockResolvedValueOnce([]).mockResolvedValueOnce(result)
    .mockResolvedValueOnce({columns: ['id'], rows: [['1']], next_token: null});
  openWorkspace();
  expect(await screen.findByText(/Run a query in a SQL tab/)).toBeTruthy();
  fireEvent.click(screen.getByRole('button', {name: 'Refresh results'}));
  expect((await screen.findByTestId('result-grid')).textContent).toBe('[["1"]]');
  expect(mocks.call.mock.calls.map(args => args[0])).toEqual([
    'athena_recent_results', 'athena_recent_results', 'athena_result_page',
  ]);
});
