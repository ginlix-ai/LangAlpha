/**
 * The default question an offer opens is about one model. A composer pick
 * made while it is open moves the thread to another, so the question must go
 * with it rather than confirm the earlier model as the default. The
 * subagents offer writes the thread's side as the default, and says so when
 * that write is refused.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { useSlotDefaultModels } from '@/hooks/useSlotDefaultModels';
import { useAllModels } from '@/hooks/useAllModels';
import { useDefaultOfferNotice, useNoticeLabels } from '../useComposerNotices';
import { SubagentsOfferNotice } from '../modelNotices';

const mocks = vi.hoisted(() => ({
  mutateAsync: vi.fn(),
  toast: vi.fn(),
  scope: 'ask',
  saved: 'model-default',
}));

vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({
    preferences: { model_preference: { preferred_model: mocks.saved, default_model_scope: mocks.scope } },
    isLoading: false,
    isLoaded: true,
  }),
}));

vi.mock('@/hooks/useAllModels', () => ({
  useAllModels: () => ({
    systemDefaults: { default_model: 'deploy-default', background_model: 'deploy-background' },
    payers: { 'model-default': 'credits', 'model-twin': 'subscription:claude-oauth' },
    metadata: {
      'model-twin': { display_name: 'Model Default' },
      'model-a': { display_name: 'Model A' },
      'model-b': { display_name: 'Model B' },
      'model-default': { display_name: 'Model Default' },
    },
  }),
}));

vi.mock('@/hooks/useUpdatePreferences', () => ({
  useUpdatePreferences: () => ({ mutateAsync: mocks.mutateAsync, isPending: false }),
}));

vi.mock('@/components/ui/use-toast', () => ({
  toast: mocks.toast,
}));

function Offer({ model }: { model: string }) {
  const labels = useNoticeLabels(useAllModels());
  const defaultModel = useSlotDefaultModels().default;
  const notice = useDefaultOfferNotice('thread', {
    offer: defaultModel ? { model, defaultModel } : null, dismissOffer: vi.fn(), expireOffer: vi.fn(),
  }, labels);
  return notice?.content;
}

describe('DefaultModelOfferNotice', () => {
  beforeEach(() => {
    mocks.scope = 'ask';
    mocks.saved = 'model-default';
    mocks.mutateAsync.mockReset();
  });

  it('keeps identical model names distinct when asking which threads to move', () => {
    renderWithProviders(<Offer model="model-twin" />);
    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    expect(screen.getByRole('radiogroup')).toHaveAccessibleName(/Model Default · Claude plan/);
    expect(screen.getByRole('radio', { checked: false })).toHaveAccessibleName(/Model Default · .*credits/);
  });

  it('uses a remembered scope without asking again', async () => {
    mocks.scope = 'existing_threads';
    mocks.mutateAsync.mockResolvedValue({});
    renderWithProviders(<Offer model="model-a" />);
    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    await waitFor(() => expect(mocks.mutateAsync).toHaveBeenCalledWith({
      model_preference: { preferred_model: 'model-a' }, apply_default_to: 'existing_threads',
    }));
    expect(screen.queryByRole('radiogroup')).toBeNull();
  });

  it('drops an open default question when the thread moves to another model', async () => {
    const { rerender } = renderWithProviders(<Offer model="model-a" />);

    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    await waitFor(() => expect(screen.getByText('Make Model A your default model?')).toBeTruthy());

    rerender(<Offer model="model-b" />);

    expect(screen.queryByText('Make Model A your default model?')).toBeNull();
    expect(screen.queryByRole('radiogroup')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    expect(await screen.findByText('Make Model B your default model?')).toBeInTheDocument();
    expect(mocks.mutateAsync).not.toHaveBeenCalled();
  });

  it('reopens the offer if the saved default changes while deciding which threads to move', () => {
    const { rerender } = renderWithProviders(<Offer model="model-a" />);
    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    expect(screen.getByRole('radio', { checked: false })).toHaveAccessibleName(/Model Default/);
    mocks.saved = 'model-b';
    rerender(<Offer model="model-a" />);
    expect(screen.queryByRole('radiogroup')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    expect(screen.getByRole('radio', { checked: false })).toHaveAccessibleName(/Model B/);
  });

  it('keeps focus with the question that replaces its button, and returns it on cancel', async () => {
    renderWithProviders(<Offer model="model-a" />);

    fireEvent.click(screen.getByRole('button', { name: 'Make default' }));
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('radio', { checked: true })));

    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Make default' }));
  });
});

describe('SubagentsOfferNotice', () => {
  beforeEach(() => {
    mocks.mutateAsync.mockReset().mockResolvedValue({});
    mocks.toast.mockReset();
  });

  it("makes the thread's side the default", () => {
    renderWithProviders(<SubagentsOfferNotice allowed={false} />);
    fireEvent.click(screen.getByRole('button', { name: 'Turn off by default' }));
    expect(mocks.mutateAsync).toHaveBeenCalledWith({ other_preference: { subagents_default: false } });
  });

  it('says so when the default could not be saved', async () => {
    mocks.mutateAsync.mockRejectedValue(new Error('500'));
    renderWithProviders(<SubagentsOfferNotice allowed />);
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Turn on by default' })); });
    expect(mocks.toast).toHaveBeenCalledWith(expect.objectContaining({ variant: 'destructive' }));
  });
});
