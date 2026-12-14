// @vitest-environment jsdom
import {cleanup, fireEvent, render, screen, waitFor} from '@testing-library/react';
import {afterEach, expect, it, vi} from 'vitest';

const mocks = vi.hoisted(() => ({
  rpc: vi.fn(),
  call: vi.fn(),
  showInfo: vi.fn(),
  showError: vi.fn(),
}));

vi.mock('@tabularis/plugin-api', () => ({
  defineSlot: (_name: string, component: unknown) => ({component}),
  usePluginWorkspace: () => ({openWorkspace: vi.fn()}),
  usePluginRpc: mocks.rpc,
  usePluginToast: () => ({showInfo: mocks.showInfo, showError: mocks.showError}),
}));

import CacheAction from './cache-action';

const explorerContext = {connectionName: null, schema: null};

afterEach(() => {
  cleanup();
  vi.resetAllMocks();
});

it('clears only the saved Athena connection shown in the explorer', async () => {
  mocks.rpc.mockReturnValue({call: mocks.call});
  mocks.call.mockResolvedValue({cleared: true});
  const {rerender} = render(<CacheAction pluginId="amazon-athena"
    context={{...explorerContext, driver: 'amazon-redshift', connectionId: 'other'}} />);
  expect(screen.queryByRole('button')).toBeNull();
  rerender(<CacheAction pluginId="amazon-athena"
    context={{...explorerContext, driver: 'amazon-athena', connectionId: ''}} />);
  expect(screen.queryByRole('button')).toBeNull();
  rerender(<CacheAction pluginId="amazon-athena"
    context={{...explorerContext, schema: 'analytics', driver: 'amazon-athena', connectionId: 'athena-connection'}} />);
  fireEvent.click(screen.getByText('Clear schema cache', {selector: 'button'}));
  expect(mocks.rpc).toHaveBeenCalledWith('amazon-athena', 'athena-connection');
  await waitFor(() => expect(mocks.showInfo).toHaveBeenCalledWith(expect.stringContaining('discovery finished')));
  expect(mocks.call.mock.calls).toEqual([
    ['athena_clear_cache', {}],
    ['athena_refresh_catalog', {schema: 'analytics'}],
  ]);
});

it('shows a cache clear failure and enables retry', async () => {
  mocks.rpc.mockReturnValue({call: mocks.call});
  mocks.call.mockRejectedValue(new Error('Cache unavailable'));
  render(<CacheAction pluginId="amazon-athena"
    context={{...explorerContext, driver: 'amazon-athena', connectionId: 'athena-connection'}} />);
  const button = screen.getByRole<HTMLButtonElement>('button', {name: 'Clear schema cache'});
  fireEvent.click(button);
  expect(button.disabled).toBe(true);
  await waitFor(() => expect(mocks.showError).toHaveBeenCalledOnce());
  expect(button.disabled).toBe(false);
  expect(mocks.showInfo).not.toHaveBeenCalled();
  expect(mocks.call).toHaveBeenCalledExactlyOnceWith('athena_clear_cache', {});
});

it('distinguishes discovery failure from a failed clear', async () => {
  mocks.rpc.mockReturnValue({call: mocks.call});
  mocks.call.mockResolvedValueOnce({cleared: true}).mockRejectedValueOnce(new Error('Discovery failed'));
  render(<CacheAction pluginId="amazon-athena"
    context={{...explorerContext, driver: 'amazon-athena', connectionId: 'athena-connection'}} />);
  fireEvent.click(screen.getByRole('button', {name: 'Clear schema cache'}));
  await waitFor(() => expect(mocks.showError).toHaveBeenCalledWith(expect.stringContaining('cache cleared')));
  expect(mocks.showInfo).not.toHaveBeenCalled();
});
