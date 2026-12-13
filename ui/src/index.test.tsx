// @vitest-environment jsdom
import {cleanup, fireEvent, render, screen} from '@testing-library/react';
import {afterEach, expect, it, vi} from 'vitest';

vi.mock('@tabularis/plugin-api', () => ({
  defineSlot: (_name: string, component: unknown) => ({component}),
}));

import Form from './index';

afterEach(cleanup);

it('restores saved Athena fields and updates the workgroup through the host', () => {
  const setExtraField = vi.fn();
  render(<Form pluginId="amazon-athena" context={{driver: 'amazon-athena', extra: {profile: 'test-profile', workgroup: 'test'},
    setExtraField, credentialFieldsHidden: true, setCredentialFieldsHidden: vi.fn()}} />);
  expect((screen.getByLabelText('AWS profile') as HTMLInputElement).value).toBe('test-profile');
  fireEvent.change(screen.getByLabelText('Workgroup'), {target: {value: 'analytics'}});
  expect(setExtraField).toHaveBeenCalledWith('workgroup', 'analytics');
});

it('uses the AWS profile in place of the host credential picker', () => {
  const setCredentialFieldsHidden = vi.fn();
  render(<Form pluginId="amazon-athena" context={{
    driver: 'amazon-athena', extra: {}, setExtraField: vi.fn(),
    credentialFieldsHidden: false, setCredentialFieldsHidden,
  }} />);

  expect(setCredentialFieldsHidden).toHaveBeenCalledWith(true);
  expect((screen.getByRole('radio', {name: 'IAM access keys'}) as HTMLInputElement).disabled).toBe(true);
  expect(screen.getByRole('textbox', {name: 'AWS profile'}).getAttribute('aria-describedby')).toBeTruthy();
  const catalog = screen.getByRole('textbox', {name: 'Data catalog'}) as HTMLInputElement;
  expect(catalog.required).toBe(false);
  expect(catalog.placeholder).toBe('AwsDataCatalog');
});

it('sends access keys and the session token only to the plugin keychain fields', () => {
  const setExtraField = vi.fn();
  const setSecretField = vi.fn();
  const context = {
    driver: 'amazon-athena', extra: {profile: 'sso-example'}, setExtraField,
    credentialFieldsHidden: true, setCredentialFieldsHidden: vi.fn(), setSecretField,
  };
  const form = render(<Form pluginId="amazon-athena" context={context} />);
  expect((screen.getByRole('radio', {name: 'Identity Center (SSO)'}) as HTMLInputElement).checked).toBe(true);
  fireEvent.click(screen.getByRole('radio', {name: 'IAM access keys'}));
  expect(setExtraField).toHaveBeenCalledWith('aws_identity', 'access_keys');

  form.rerender(<Form pluginId="amazon-athena" context={{
    ...context, extra: {...context.extra, aws_identity: 'access_keys'},
    secretFields: {
      session_token: {value: '', hasStoredValue: true, dirty: false},
    },
  }} />);
  expect((screen.getByRole('radio', {name: 'IAM access keys'}) as HTMLInputElement).checked).toBe(true);
  expect(screen.queryByLabelText('AWS profile')).toBeNull();
  fireEvent.change(screen.getByLabelText('Access key ID'), {target: {value: ' ASIAFIXTURE '}});
  fireEvent.change(screen.getByLabelText('Secret access key'), {target: {value: 'fixture-secret'}});
  fireEvent.change(screen.getByLabelText('Session token'), {target: {value: 'fixture-token'}});
  fireEvent.click(screen.getByRole('button', {name: 'Remove saved session token'}));
  expect(setSecretField.mock.calls).toEqual([
    ['access_key_id', 'ASIAFIXTURE'], ['secret_access_key', 'fixture-secret'],
    ['session_token', 'fixture-token'], ['session_token', ''],
  ]);
  expect(setExtraField.mock.calls).toEqual([['aws_identity', 'access_keys']]);
  fireEvent.click(screen.getByRole('radio', {name: 'Identity Center (SSO)'}));
  expect(setExtraField).toHaveBeenLastCalledWith('aws_identity', 'profile');
  form.rerender(<Form pluginId="amazon-athena" context={context} />);
  expect((screen.getByLabelText('AWS profile') as HTMLInputElement).value).toBe('sso-example');
});
