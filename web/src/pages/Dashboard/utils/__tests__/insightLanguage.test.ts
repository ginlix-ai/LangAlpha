// @vitest-environment node
import { afterEach, describe, expect, it, vi } from 'vitest';

const apiMock = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn(), put: vi.fn(), delete: vi.fn() }));
vi.mock('@/api/client', () => ({ api: apiMock }));

import i18n from '@/i18n';
import { generatePersonalizedInsight } from '../api';

describe('generatePersonalizedInsight', () => {
  const shown = i18n.language;
  afterEach(() => {
    i18n.language = shown;
  });

  it('asks for the brief in the language on screen, not the browser’s', async () => {
    apiMock.post.mockResolvedValueOnce({ data: {} });
    i18n.language = 'zh-CN';
    await generatePersonalizedInsight();
    expect(apiMock.post).toHaveBeenCalledWith('/api/v1/insights/generate', undefined, {
      params: { locale: 'zh-CN' },
    });
  });
});
