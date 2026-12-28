/** Where room is short, a model's name beside its maker's mark drops the
 *  brand word the mark already shows. */
import { describe, it, expect } from 'vitest';
import { nameBesideHost, nameBesideMark } from '../providerArt';

describe('nameBesideMark', () => {
  it('drops the brand word its mark stands for, keeping it for a screen reader', () => {
    expect(nameBesideMark('Claude Opus 5.5', 'anthropic')).toEqual({ shown: 'Opus 5.5', brand: 'Claude' });
    expect(nameBesideMark('Claude Opus 5.5', 'claude-code').shown).toBe('Opus 5.5');
  });

  it('drops it before a version, whether a space, a hyphen or nothing comes between', () => {
    expect(nameBesideMark('Grok 4.7', 'grok-oauth').shown).toBe('4.7');
    expect(nameBesideMark('GPT-6.2 Sol', 'codex-oauth').shown).toBe('6.2 Sol');
    expect(nameBesideMark('DeepSeek-V4.1-Flash', 'deepseek').shown).toBe('V4.1-Flash');
    expect(nameBesideMark('Qwen3.8 Max', 'dashscope-intl').shown).toBe('3.8 Max');
    expect(nameBesideMark('GLM-5.3 (CN)', 'z-ai-cn').shown).toBe('5.3 (CN)');
  });

  it('keeps a name that only begins with the same letters, or is the brand word alone', () => {
    expect(nameBesideMark('Grokker 2', 'xai').shown).toBe('Grokker 2');
    expect(nameBesideMark('Claude', 'anthropic').shown).toBe('Claude');
    expect(nameBesideMark('Claude ', 'anthropic').shown).toBe('Claude ');
  });

  it('keeps the name of a model whose host serves many makers, or that has no mark', () => {
    expect(nameBesideMark('Claude Opus 5.5', 'openrouter').shown).toBe('Claude Opus 5.5');
    expect(nameBesideMark('Claude Opus 5.5', 'my-gateway').shown).toBe('Claude Opus 5.5');
    expect(nameBesideMark('Claude Opus 5.5', undefined).shown).toBe('Claude Opus 5.5');
  });

  it('drops the host its mark names, and only beside that mark', () => {
    expect(nameBesideHost('GLM-5.4 (Fireworks)', 'fireworks')).toEqual({ shown: 'GLM-5.4', host: ' (Fireworks)' });
    expect(nameBesideHost('GLM-5.3 (CN)', 'z-ai-cn')).toEqual({ shown: 'GLM-5.3 (CN)' });
    expect(nameBesideHost('GLM-5.4 (Fireworks)', undefined).shown).toBe('GLM-5.4 (Fireworks)');
  });
});
