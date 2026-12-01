import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';


import { cdfApiFetch, parseJsonResponse } from './api-helpers';

describe('cdfApiFetch', () => {
  it('authenticates and passes token in Authorization header', async () => {
    const mockClient = {
      authenticate: vi.fn().mockResolvedValue('test-token-abc'),
    } as unknown as CogniteClient;

    const mockFetch = vi.fn().mockResolvedValue(new Response('{}', { status: 200 }));
    vi.stubGlobal('fetch', mockFetch);

    await cdfApiFetch(mockClient, 'https://api.example.com/endpoint');

    const [, options] = mockFetch.mock.calls[0] as [string, RequestInit];
    const headers = options.headers as Record<string, string>;
    expect(headers['Authorization']).toBe('Bearer test-token-abc');
    expect(headers['Content-Type']).toBe('application/json');
    expect(headers['cdf-version']).toBe('20250919-alpha');

    vi.unstubAllGlobals();
  });

  it('passes additional headers alongside auth headers', async () => {
    const mockClient = {
      authenticate: vi.fn().mockResolvedValue('tok'),
    } as unknown as CogniteClient;

    const mockFetch = vi.fn().mockResolvedValue(new Response('{}', { status: 200 }));
    vi.stubGlobal('fetch', mockFetch);

    await cdfApiFetch(mockClient, 'https://api.example.com/ep', {
      method: 'POST',
      headers: { 'X-Custom': 'value' },
    });

    const [, options] = mockFetch.mock.calls[0] as [string, RequestInit];
    const headers = options.headers as Record<string, string>;
    expect(headers['X-Custom']).toBe('value');
    expect(options.method).toBe('POST');

    vi.unstubAllGlobals();
  });
});

describe('parseJsonResponse', () => {
  it('parses JSON from successful response', async () => {
    const response = new Response(JSON.stringify({ value: 42 }), { status: 200 });
    const result = await parseJsonResponse<{ value: number }>(response);
    expect(result.value).toBe(42);
  });

  it('throws on non-OK response', async () => {
    const response = new Response('Not Found', { status: 404, statusText: 'Not Found' });
    await expect(parseJsonResponse(response)).rejects.toThrow('API request failed');
    await expect(parseJsonResponse(response)).rejects.toThrow('404');
  });
});
