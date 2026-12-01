import type { CogniteClient } from '@cognite/sdk';

export type MockCogniteClientShape = {
  project: string;
  authenticate?: () => Promise<string | undefined>;
  getBaseUrl?: () => string;
  getDefaultRequestHeaders?: () => Record<string, string>;
  post?: CogniteClient['post'];
  files?: { retrieve: (ids: object[]) => Promise<object[]> };
};

const defaultMockCogniteClient: MockCogniteClientShape = {
  project: 'test-project',
  authenticate: async () => 'test-token',
  getBaseUrl: () => 'https://api.cognitedata.com',
  getDefaultRequestHeaders: () => ({ Authorization: 'Bearer test-token' }),
};

export function createMockCogniteClient(
  overrides: Partial<MockCogniteClientShape> = {},
): CogniteClient {
  return { ...defaultMockCogniteClient, ...overrides } as CogniteClient;
}
