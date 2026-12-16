import type { CogniteClient } from "@cognite/sdk";
import { CogniteError } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import fixture from "../__mocks__/app-config.fixture.json";
import { type AppConfigLoadError, createDmsAppConfigService } from "./AppConfigService";
import { BLUEPRINT_CONFIG_LOCATION } from "./config-location";

function makeClient(options: {
  models?: Array<Record<string, unknown>>;
  retrieveResult?: { items: Array<Record<string, unknown>> };
  retrieveError?: unknown;
}): CogniteClient {
  return {
    dataModels: {
      list: vi.fn(() => ({
        autoPagingToArray: vi.fn(async () => options.models ?? []),
      })),
    },
    instances: {
      retrieve: vi.fn(async () => {
        if (options.retrieveError) throw options.retrieveError;
        return options.retrieveResult ?? { items: [] };
      }),
    },
  } as unknown as CogniteClient;
}

describe("DmsAppConfigService", () => {
  it("lists data models with allVersions=false, picks latest BlueprintConfig_SOL, and retrieves the node", async () => {
    const client = makeClient({
      models: [
        {
          space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
          externalId: BLUEPRINT_CONFIG_LOCATION.dataModelExternalId,
          version: "v1",
          views: [
            {
              space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
              externalId: BLUEPRINT_CONFIG_LOCATION.viewExternalId,
              version: "v1",
            },
          ],
        },
        {
          space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
          externalId: BLUEPRINT_CONFIG_LOCATION.dataModelExternalId,
          version: "v2",
          views: [
            {
              space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
              externalId: BLUEPRINT_CONFIG_LOCATION.viewExternalId,
              version: "v2",
            },
          ],
        },
      ],
      retrieveResult: {
        items: [
          {
            instanceType: "node",
            space: BLUEPRINT_CONFIG_LOCATION.instanceSpace,
            externalId: BLUEPRINT_CONFIG_LOCATION.nodeExternalId,
            properties: {
              [BLUEPRINT_CONFIG_LOCATION.schemaSpace]: {
                [`${BLUEPRINT_CONFIG_LOCATION.viewExternalId}/v2`]: structuredClone(fixture),
              },
            },
          },
        ],
      },
    });

    const service = createDmsAppConfigService(client);
    const config = await service.load();
    expect(config.app.externalId).toBe("blueprint");
    expect(client.dataModels.list).toHaveBeenCalledWith(
      expect.objectContaining({
        space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
        allVersions: false,
      })
    );
  });

  it("maps 404 to notFound", async () => {
    const client = makeClient({
      models: [
        {
          space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
          externalId: BLUEPRINT_CONFIG_LOCATION.dataModelExternalId,
          version: "v1",
          views: [
            {
              space: BLUEPRINT_CONFIG_LOCATION.schemaSpace,
              externalId: BLUEPRINT_CONFIG_LOCATION.viewExternalId,
              version: "v1",
            },
          ],
        },
      ],
      retrieveError: new CogniteError("not found", 404),
    });

    const service = createDmsAppConfigService(client);
    await expect(service.load()).rejects.toMatchObject({
      name: "AppConfigLoadError",
      kind: "notFound",
    } satisfies Partial<AppConfigLoadError>);
  });
});
