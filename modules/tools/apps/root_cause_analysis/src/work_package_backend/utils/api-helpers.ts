/**
 * API Helper Utilities
 * Authenticated CDF API calls - framework-agnostic
 */

import type { CogniteClient } from '@cognite/sdk';

async function createCdfApiHeaders(
  client: CogniteClient,
  additionalHeaders: Record<string, string> = {},
): Promise<Record<string, string>> {
  const token = await client.authenticate();
  return {
    Authorization: `Bearer ${token}`,
    'Content-Type': 'application/json',
    'cdf-version': '20250919-alpha',
    ...additionalHeaders,
  };
}

export async function cdfApiFetch(
  client: CogniteClient,
  url: string,
  options: RequestInit = {},
): Promise<Response> {
  const headers = await createCdfApiHeaders(
    client,
    options.headers as Record<string, string>,
  );
  return fetch(url, {
    ...options,
    headers: {
      ...headers,
      ...(options.headers as Record<string, string>),
    },
  });
}

export async function parseJsonResponse<T>(response: Response): Promise<T> {
  if (!response.ok) {
    throw new Error(
      `API request failed: ${response.statusText} (${response.status})`,
    );
  }
  return response.json() as Promise<T>;
}
