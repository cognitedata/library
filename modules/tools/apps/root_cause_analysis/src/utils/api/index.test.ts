import { describe, expect, it, vi } from 'vitest';

import { getClientConfig } from '@/services/cdfHttp';
import { createMockCogniteClient } from '@/test/createMockCogniteClient';
import {
  AGENTS_CACHE_TTL_MS,
  CDF_API_VERSION,
  MAX_MESSAGES_PER_TURN,
  buildChatCompletionsPath,
  buildChatCompletionsUrl,
} from '@/utils/api';

describe(getClientConfig.name, () => {
  it('reads base URL and headers from the SDK client after authentication', async () => {
    const client = createMockCogniteClient({
      authenticate: vi.fn().mockResolvedValue('token'),
      getBaseUrl: () => 'https://custom.cognitedata.com',
      getDefaultRequestHeaders: () => ({ Authorization: 'Bearer token' }),
    });

    await expect(getClientConfig(client)).resolves.toEqual({
      baseUrl: 'https://custom.cognitedata.com',
      headers: { Authorization: 'Bearer token' },
    });
    expect(client.authenticate).toHaveBeenCalledOnce();
  });

  it('authenticates before reading headers', async () => {
    const client = createMockCogniteClient({
      authenticate: vi.fn().mockResolvedValue('token'),
      getBaseUrl: () => 'https://api.cognitedata.com',
      getDefaultRequestHeaders: () => ({}),
    });

    await getClientConfig(client);

    expect(client.authenticate).toHaveBeenCalledOnce();
  });
});

describe('API path builders', () => {
  it('builds the chat completions path for a project', () => {
    expect(buildChatCompletionsPath('test-project')).toBe(
      '/api/v1/projects/test-project/ai/openai/chat/completions',
    );
  });

  it('builds the full chat completions URL from base URL and project', () => {
    expect(buildChatCompletionsUrl('test-project', 'https://api.cognitedata.com')).toBe(
      'https://api.cognitedata.com/api/v1/projects/test-project/ai/openai/chat/completions',
    );
  });
});

describe('API constants', () => {
  it('exports the alpha API version and agent limits', () => {
    expect(CDF_API_VERSION).toBe('alpha');
    expect(MAX_MESSAGES_PER_TURN).toBe(100);
    expect(AGENTS_CACHE_TTL_MS).toBe(5 * 60 * 1000);
  });
});
