import { describe, expect, it } from 'vitest';

import { getClientConfig } from '@/services/cdfHttp';
import { createMockCogniteClient } from '@/test/createMockCogniteClient';

describe(createMockCogniteClient.name, () => {
  it('provides defaults used by agent API helpers', async () => {
    const client = createMockCogniteClient();

    expect(client.project).toBe('test-project');
    await expect(getClientConfig(client)).resolves.toEqual({
      baseUrl: 'https://api.cognitedata.com',
      headers: { Authorization: 'Bearer test-token' },
    });
  });

  it('merges overrides', async () => {
    const client = createMockCogniteClient({
      project: 'custom-project',
      getBaseUrl: () => 'https://custom.cognitedata.com',
    });

    expect(client.project).toBe('custom-project');
    await expect(getClientConfig(client)).resolves.toMatchObject({
      baseUrl: 'https://custom.cognitedata.com',
    });
  });
});
