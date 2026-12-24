import { describe, expect, it, vi } from 'vitest';
import { useState } from 'react';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { BotStudio, type BotStudioProps } from '../BotStudio';
import type { BotLook, CharacterLook } from '../look';

const base: CharacterLook = { kind: 'character', shape: 'pebble', hue: 'teal', eyes: 'dots', accessory: 'none', face: true, kit: 'standard' };

function Studio({ initial = base, onChange, ...props }: Partial<BotStudioProps> & { initial?: BotLook }) {
  const [look, setLook] = useState<BotLook>(initial);
  return (
    <BotStudio
      look={look}
      name="Iris"
      onChange={(next) => { setLook(next); onChange?.(next); }}
      {...props}
    />
  );
}

const group = (name: string) => screen.getByRole('radiogroup', { name });
/** Face and Kit, two answers each: a segmented row of pressed buttons. */
const toggle = (name: string, option: string) => within(screen.getByRole('group', { name })).getByRole('button', { name: option });
const preview = () => screen.getByTestId('bot-studio-preview').querySelector('svg')!;

describe('BotStudio', () => {
  it('picks a part from its chips', async () => {
    const onChange = vi.fn();
    render(<Studio onChange={onChange} />);
    await userEvent.click(within(group('Body')).getByRole('radio', { name: 'Cloud' }));
    expect(onChange).toHaveBeenLastCalledWith({ ...base, shape: 'cloud' });
    await userEvent.click(within(group('Color')).getByRole('radio', { name: 'Rose' }));
    await userEvent.click(within(group('Eyes')).getByRole('radio', { name: 'Calm' }));
    await userEvent.click(within(group('Accessory')).getByRole('radio', { name: 'Headphones' }));
    await userEvent.click(toggle('Face', 'No face'));
    expect(toggle('Face', 'No face')).toHaveAttribute('aria-pressed', 'true');
    expect(onChange).toHaveBeenLastCalledWith({ ...base, shape: 'cloud', hue: 'rose', eyes: 'calm', accessory: 'headphones', face: false });
  });

  it('offers the panda parts only with the panda kit', async () => {
    render(<Studio />);
    expect(within(group('Color')).queryByRole('radio', { name: 'Snow' })).toBeNull();
    expect(within(group('Accessory')).queryByRole('radio', { name: 'Bamboo' })).toBeNull();
    await userEvent.click(toggle('Kit', 'Panda'));
    expect(within(group('Color')).getByRole('radio', { name: 'Snow' })).toBeChecked();
    expect(within(group('Color')).getByRole('radio', { name: 'Ink' })).toBeTruthy();
    await userEvent.click(within(group('Accessory')).getByRole('radio', { name: 'Bamboo' }));
    expect(preview().querySelector('[data-part="ears"]')).not.toBeNull();
    await userEvent.click(toggle('Kit', 'Standard'));
    expect(within(group('Accessory')).getByRole('radio', { name: 'None' })).toBeChecked();
    expect(within(group('Color')).getByRole('radio', { name: 'Teal' })).toBeChecked();
  });

  it('applies a description, and says so when no word names a part', async () => {
    const onChange = vi.fn();
    render(<Studio onChange={onChange} />);
    const field = screen.getByLabelText('Describe it');
    await userEvent.type(field, 'a calm blue bean with glasses{Enter}');
    expect(onChange).toHaveBeenLastCalledWith({ ...base, eyes: 'calm', hue: 'blue', shape: 'bean', accessory: 'glasses' });
    await userEvent.clear(field);
    await userEvent.type(field, 'something lovely');
    await userEvent.click(screen.getByRole('button', { name: 'Apply' }));
    expect(screen.getByText(/No parts matched/)).toBeTruthy();
  });

  it('says so when the words name parts the look already has, not that none matched', async () => {
    const onChange = vi.fn();
    render(<Studio onChange={onChange} />);
    await userEvent.type(screen.getByLabelText('Describe it'), 'teal{Enter}');
    expect(onChange).not.toHaveBeenCalled();
    expect(screen.getByText('The look already matches.')).toBeTruthy();
    expect(screen.queryByText(/No parts matched/)).toBeNull();
  });

  it('shows each state in the preview', async () => {
    render(<Studio />);
    expect(preview().getAttribute('data-state')).toBe('idle');
    await userEvent.click(within(group('State')).getByRole('radio', { name: 'Sleeping' }));
    expect(preview().getAttribute('data-state')).toBe('sleeping');
    expect(screen.getByText(/its computer is stopped/)).toBeTruthy();
  });

  it('shuffles within the kit', async () => {
    const onChange = vi.fn();
    render(<Studio onChange={onChange} />);
    await userEvent.click(screen.getByRole('button', { name: 'Shuffle' }));
    expect(onChange).toHaveBeenCalledTimes(1);
    expect(onChange.mock.calls[0][0]).toMatchObject({ kind: 'character', kit: 'standard', face: true });
  });

  it('uploads a photo, and gives it up for a character', async () => {
    const onUpload = vi.fn(() => Promise.resolve());
    const onChange = vi.fn();
    const { rerender } = render(<BotStudio look={base} name="Iris" onChange={onChange} photoUpload={{ enabled: true, types: ['image/png'], onUpload }} />);
    expect(screen.getByTestId('bot-studio-file')).toHaveAttribute('accept', 'image/png');
    const file = new File(['x'], 'iris.png', { type: 'image/png' });
    await userEvent.upload(screen.getByTestId('bot-studio-file'), file);
    expect(onUpload).toHaveBeenCalledWith(file);
    rerender(<BotStudio look={{ kind: 'photo', url: 'https://example.com/iris.png' }} name="Iris" onChange={onChange} photoUpload={{ enabled: true, onUpload }} />);
    expect(screen.queryByRole('radiogroup', { name: 'Body' })).toBeNull();
    await waitFor(() => expect(screen.getByRole('button', { name: 'Use a character instead' })).toBeEnabled());
    await userEvent.click(screen.getByRole('button', { name: 'Use a character instead' }));
    expect(onChange).toHaveBeenCalledWith(expect.objectContaining({ kind: 'character' }));
  });

  it('has no upload without photo storage', () => {
    render(<BotStudio look={base} name="Iris" onChange={() => {}} photoUpload={{ enabled: false, onUpload: vi.fn() }} />);
    expect(screen.queryByRole('button', { name: 'Upload a photo' })).toBeNull();
  });

  it('lets a photo give way to a character with no photo storage', async () => {
    const onChange = vi.fn();
    render(<BotStudio look={{ kind: 'photo', url: 'https://example.com/iris.png' }} name="Iris" onChange={onChange} />);
    expect(screen.queryByRole('button', { name: /photo/i })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Use a character instead' }));
    expect(onChange).toHaveBeenCalledWith(expect.objectContaining({ kind: 'character' }));
  });

  it('draws the character where the photo no longer loads', () => {
    render(<BotStudio look={{ kind: 'photo', url: 'https://example.com/gone.png' }} name="Iris" onChange={() => {}} />);
    const preview = screen.getByTestId('bot-studio-preview');
    const img = preview.querySelector('img')!;
    fireEvent.error(img);
    expect(preview.querySelector('img')).toBeNull();
    expect(screen.getByRole('button', { name: 'Use a character instead' })).toBeInTheDocument();
  });
});
