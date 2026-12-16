import type { CogniteClient } from "@cognite/sdk";
import { vi } from "vitest";

function defaultTestJwt(): string {
  const body = btoa(
    JSON.stringify({
      email: "test@test.com",
      ext: { email: "test@test.com", fuid: "test-fuid", ext_group_ids: [] as string[] },
    })
  ).replace(/=+$/, "");
  return `h.${body}.s`;
}

/**
 * Returns a CogniteClient-shaped test double with common API surfaces stubbed as `vi.fn()`.
 * Pass `overrides` to replace top-level properties (e.g. a real `authenticate` implementation).
 */
export function createMockCogniteClient(overrides: Partial<CogniteClient> = {}): CogniteClient {
  const instances = {
    list: vi.fn().mockResolvedValue({ items: [] }),
    retrieve: vi.fn().mockResolvedValue({ items: [] }),
    upsert: vi.fn().mockResolvedValue({ items: [] }),
    delete: vi.fn().mockResolvedValue({}),
    search: vi.fn().mockResolvedValue({ items: [] }),
    aggregate: vi.fn().mockResolvedValue({ items: [] }),
    query: vi.fn().mockResolvedValue({ items: {} }),
    sync: vi.fn().mockResolvedValue({ items: {} }),
  };

  const views = {
    list: vi.fn().mockReturnValue({
      autoPagingToArray: vi.fn().mockResolvedValue([]),
    }),
    retrieve: vi.fn().mockResolvedValue({ items: [] }),
  };

  const datapoints = {
    retrieve: vi.fn().mockResolvedValue([]),
    retrieveLatest: vi.fn().mockResolvedValue([]),
    insert: vi.fn().mockResolvedValue({}),
    delete: vi.fn().mockResolvedValue({}),
  };

  const timeseries = {
    list: vi.fn().mockResolvedValue({ items: [] }),
    retrieve: vi.fn().mockResolvedValue([]),
    search: vi.fn().mockResolvedValue([]),
    create: vi.fn().mockResolvedValue([]),
    update: vi.fn().mockResolvedValue([]),
    delete: vi.fn().mockResolvedValue({}),
    syntheticQuery: vi.fn().mockResolvedValue([]),
  };

  const files = {
    list: vi.fn().mockResolvedValue({ items: [] }),
    retrieve: vi.fn().mockResolvedValue([]),
    upload: vi.fn().mockResolvedValue({}),
    delete: vi.fn().mockResolvedValue({}),
    download: vi.fn().mockResolvedValue([]),
    search: vi.fn().mockResolvedValue([]),
    getDownloadUrls: vi.fn().mockResolvedValue([]),
  };

  const groups = {
    list: vi.fn().mockResolvedValue([]),
  };

  const profiles = {
    list: vi.fn().mockReturnValue({
      autoPagingToArray: vi.fn().mockResolvedValue([]),
    }),
    search: vi.fn().mockResolvedValue([]),
    me: vi.fn().mockResolvedValue({ userIdentifier: "test-user", email: "test@test.com" }),
    retrieve: vi.fn().mockResolvedValue([]),
  };

  const assets = {
    list: vi.fn().mockResolvedValue({ items: [] }),
    retrieve: vi.fn().mockResolvedValue([]),
    search: vi.fn().mockResolvedValue({ items: [] }),
    create: vi.fn().mockResolvedValue([]),
    update: vi.fn().mockResolvedValue([]),
    delete: vi.fn().mockResolvedValue({}),
  };

  const events = {
    list: vi.fn().mockResolvedValue({ items: [] }),
    retrieve: vi.fn().mockResolvedValue([]),
    search: vi.fn().mockResolvedValue({ items: [] }),
    create: vi.fn().mockResolvedValue([]),
    update: vi.fn().mockResolvedValue([]),
    delete: vi.fn().mockResolvedValue({}),
  };

  const raw = {
    listDatabases: vi.fn().mockReturnValue({
      autoPagingToArray: vi.fn().mockResolvedValue([]),
    }),
    createDatabases: vi.fn().mockResolvedValue([]),
    listTables: vi.fn().mockReturnValue({
      autoPagingToArray: vi.fn().mockResolvedValue([]),
    }),
    createTables: vi.fn().mockResolvedValue([]),
    insertRows: vi.fn().mockResolvedValue({}),
  };

  const base: Partial<CogniteClient> = {
    project: "test-project",
    authenticate: vi.fn().mockResolvedValue(defaultTestJwt()),
    instances: instances as unknown as CogniteClient["instances"],
    views: views as unknown as CogniteClient["views"],
    datapoints: datapoints as unknown as CogniteClient["datapoints"],
    timeseries: timeseries as unknown as CogniteClient["timeseries"],
    files: files as unknown as CogniteClient["files"],
    groups: groups as unknown as CogniteClient["groups"],
    profiles: profiles as unknown as CogniteClient["profiles"],
    assets: assets as unknown as CogniteClient["assets"],
    events: events as unknown as CogniteClient["events"],
    raw: raw as unknown as CogniteClient["raw"],
    ...overrides,
  };

  return base as CogniteClient;
}
