import { describe, it, expect, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import { mcpOwnClientNeeded } from '@/pages/ChatAgent/utils/api/mcpOauth';
import { OwnClientDialog } from '../components/OwnClientDialog';

const refusal = (detail: unknown) => ({ response: { status: 422, data: { detail } } });

const ask = mcpOwnClientNeeded(
  refusal({
    code: 'mcp_oauth_client_required',
    redirect_uri: 'https://app.test/api/v1/mcp/oauth/callback',
    token_endpoint: 'https://oauth2.vendor.test/token',
    vendor: 'Google Drive',
    docs_url: 'https://docs.test/drive',
    scope: 'drive.readonly',
  }),
)!;

function open() {
  const onConfirm = vi.fn();
  renderWithProviders(
    <OwnClientDialog
      label="Google Drive"
      ask={ask}
      pending={false}
      onConfirm={onConfirm}
      onCancel={vi.fn()}
    />,
  );
  return onConfirm;
}

const type = (label: string, value: string) =>
  fireEvent.change(screen.getByLabelText(label), { target: { value } });
const submit = () => fireEvent.click(screen.getByRole('button', { name: 'Continue' }));

describe('the form for an OAuth client registered at the vendor', () => {
  it('opens only for a start refused for want of one', () => {
    expect(mcpOwnClientNeeded(refusal('some other refusal'))).toBeNull();
    expect(mcpOwnClientNeeded(refusal({ code: 'mcp_check_failed' }))).toBeNull();
  });

  it('shows the address to register and sends what was pasted, trimmed', () => {
    const onConfirm = open();
    expect(screen.getByText(ask.redirectUri)).toBeInTheDocument();
    expect(screen.getByText(/sent to https:\/\/oauth2\.vendor\.test\/token\./)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Continue' })).toBeDisabled();

    type('Client ID', ' id-1 ');
    type('Client secret', ' sec-1\t');
    submit();

    expect(onConfirm).toHaveBeenCalledWith({
      client_id: 'id-1',
      token_endpoint: ask.tokenEndpoint,
      client_secret: 'sec-1',
      scope: 'drive.readonly',
    });
  });

  it('leaves out what was left empty, for a public client', () => {
    const onConfirm = open();
    type('Client ID', 'id-1');
    type('Scopes (optional)', '');
    submit();
    expect(onConfirm).toHaveBeenCalledWith({
      client_id: 'id-1',
      token_endpoint: ask.tokenEndpoint,
    });
  });

  it('asks for the secret again when the address it goes to changed', () => {
    const form = (tokenEndpoint: string) => (
      <OwnClientDialog
        label="Google Drive"
        ask={{ ...ask, tokenEndpoint }}
        pending={false}
        onConfirm={vi.fn()}
        onCancel={vi.fn()}
      />
    );
    const { rerender } = renderWithProviders(form('https://as.test/a/token'));
    expect(screen.queryByRole('alert')).toBeNull();
    type('Client ID', 'id-1');
    type('Client secret', 'sec-1');
    rerender(form('https://as.test/b/token'));
    expect(screen.getByRole('alert')).toHaveTextContent('https://as.test/b/token');
    expect(screen.getByLabelText('Client ID')).toHaveValue('id-1');
    expect(screen.getByLabelText('Client secret')).toHaveValue('');
  });
});
