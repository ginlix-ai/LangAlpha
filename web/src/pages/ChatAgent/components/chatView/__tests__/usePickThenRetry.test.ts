/**
 * "Continue with another model" retries only once a pick in the picker it
 * opened has saved, and on nothing if that save failed.
 */
import { describe, it, expect, vi, afterEach } from 'vitest';
import { renderHook } from '@testing-library/react';
import { onModelPickerRequest } from '@/lib/modelPickerRequest';
import { usePickThenRetry } from '../usePickThenRetry';

let off: (() => void) | null = null;
afterEach(() => { off?.(); off = null; });

const newest = () => 'a-stopped';

/** Answers the picker request as the composer does, holding its follow-up. */
function composer() {
  let then: (() => void) | undefined;
  off = onModelPickerRequest((followUp) => { then = followUp; });
  return { closeOnPick: () => then?.() };
}

describe('usePickThenRetry', () => {
  it('retries once the pick has saved', async () => {
    let save!: (saved: boolean) => void;
    const pickModel = vi.fn(() => new Promise<boolean>((resolve) => { save = resolve; }));
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(pickModel, newest));
    result.current.pickThenRetry(retry);
    result.current.onPickModel('other-model');
    picker.closeOnPick();
    await Promise.resolve();
    expect(retry).not.toHaveBeenCalled();
    save(true);
    await vi.waitFor(() => expect(retry).toHaveBeenCalledTimes(1));
    expect(pickModel).toHaveBeenCalledWith('other-model');
  });

  it('does not retry when the save failed', async () => {
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => Promise.resolve(false), newest));
    result.current.pickThenRetry(retry);
    result.current.onPickModel('other-model');
    picker.closeOnPick();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(retry).not.toHaveBeenCalled();
  });

  it('does not retry when the save failed before the picker closed', async () => {
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => Promise.resolve(false), newest));
    result.current.pickThenRetry(retry);
    // A model with levels keeps the picker open after the pick.
    result.current.onPickModel('other-model');
    await new Promise((resolve) => setTimeout(resolve, 0));
    picker.closeOnPick();
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(retry).not.toHaveBeenCalled();
  });

  it('waits on a save still in flight when the pick is the model it saves', async () => {
    let save!: (saved: boolean) => void;
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => new Promise<boolean>((resolve) => { save = resolve; }), newest));
    // Picked in the composer, then Continue before that pick has saved; the
    // picker opens on that model, whose pick saves nothing again.
    result.current.onPickModel('other-model');
    result.current.pickThenRetry(retry);
    picker.closeOnPick();
    await Promise.resolve();
    expect(retry).not.toHaveBeenCalled();
    save(true);
    await vi.waitFor(() => expect(retry).toHaveBeenCalledTimes(1));
  });

  it("reruns nothing once a newer reply took the stopped one's place", async () => {
    let save!: (saved: boolean) => void;
    let reply = 'a-stopped';
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => new Promise<boolean>((resolve) => { save = resolve; }), () => reply));
    result.current.pickThenRetry(retry);
    result.current.onPickModel('other-model');
    picker.closeOnPick();
    reply = 'a-later';
    save(true);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(retry).not.toHaveBeenCalled();
  });

  it('waits for a pick made after the close while the first save was out', async () => {
    const saves: Array<(ok: boolean) => void> = [];
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => new Promise<boolean>((resolve) => { saves.push(resolve); }), newest));
    result.current.pickThenRetry(retry);
    result.current.onPickModel('model-b');
    picker.closeOnPick();
    // Picked again in the composer before the first save landed.
    result.current.onPickModel('model-c');
    saves[0](true);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(retry).not.toHaveBeenCalled();
    saves[1](true);
    await vi.waitFor(() => expect(retry).toHaveBeenCalledTimes(1));
  });

  it('is not held back by an earlier save that failed', async () => {
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => Promise.resolve(false), newest));
    result.current.onPickModel('other-model');
    await new Promise((resolve) => setTimeout(resolve, 0));
    result.current.pickThenRetry(retry);
    picker.closeOnPick();
    await vi.waitFor(() => expect(retry).toHaveBeenCalledTimes(1));
  });

  it('retries at once on a pick of the model already in use, which saves nothing', async () => {
    const retry = vi.fn();
    const picker = composer();
    const { result } = renderHook(() => usePickThenRetry(() => Promise.resolve(true), newest));
    result.current.pickThenRetry(retry);
    picker.closeOnPick();
    await vi.waitFor(() => expect(retry).toHaveBeenCalledTimes(1));
  });
});
