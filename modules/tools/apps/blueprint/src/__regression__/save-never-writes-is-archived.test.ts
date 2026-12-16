/**
 * REGRESSION: a save must never write `isArchived`.
 *
 * Saves used to write `isArchived: blueprint.isArchived || false` on the blueprint node, so anyone
 * who had a blueprint open could undo a Delete (move to Recently deleted) just by saving.
 *
 * LOCK: only Delete / Restore (`setArchived`) write `isArchived`; the first save of a blueprint that
 * the caller explicitly created may initialize it to `false`.
 */

import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition, User } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

// Retry wrappers are a static import; run each call once so failures surface immediately.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

const user: User = { email: "me@example.com", uid: "me", role: "editor" };
const BLUEPRINT_ID = "bp-open";

const node = (externalId: string, view: ViewReference, properties: Record<string, unknown>) => ({
  instanceType: "node" as const,
  externalId,
  space: BLUEPRINT_SPACE,
  createdTime: 1,
  lastUpdatedTime: 1,
  properties: { [view.space]: { [`${view.externalId}/${view.version}`]: properties } },
});

function setup(blueprintInDms: boolean) {
  const client = createMockCogniteClient();
  const nodes: Record<string, unknown> = {
    "me@example.com": node("me@example.com", BLUEPRINT_USER_VIEW, { email: "me@example.com" }),
    ...(blueprintInDms
      ? {
          [BLUEPRINT_ID]: node(BLUEPRINT_ID, DIGITAL_BLUEPRINT_VIEW, {
            name: "Open blueprint",
            lastOpened: "2026-01-01T00:00:00.000Z",
            visibility: "PUBLIC",
            isArchived: false,
            createdBy: { space: BLUEPRINT_SPACE, externalId: "me@example.com" },
            shapes: [],
            smartTags: [],
            backgroundFiles: [],
            accessRights: [],
          }),
        }
      : {}),
  };
  vi.mocked(client.instances.query).mockRejectedValue(new Error("query unavailable in unit test"));
  vi.mocked(client.instances.retrieve).mockImplementation(
    async (req) =>
      ({ items: (req.items ?? []).map((item) => nodes[item.externalId]).filter(Boolean) }) as never
  );
  return { client, service: new BlueprintDMSService(client, user) };
}

function writtenRootProperties(client: CogniteClient) {
  const roots = vi
    .mocked(client.instances.upsert)
    .mock.calls.flatMap((call) => call[0].items ?? [])
    .filter((item) => item.externalId === BLUEPRINT_ID && item.instanceType === "node");
  return roots.map(
    (item) =>
      (item as { sources: Array<{ properties: Record<string, unknown> }> }).sources[0]?.properties
  );
}

describe("REGRESSION: saves never write isArchived", () => {
  it.each([false, true])(
    "a blueprint opened before it was deleted keeps whatever isArchived DMS holds (definition says %s)",
    async (isArchivedInDefinition) => {
      const { client, service } = setup(true);
      const { definition } = await service.load(BLUEPRINT_ID);
      expect(definition.isArchived).toBe(false);

      const edited: BlueprintDefinition = {
        ...definition,
        name: "Renamed while someone deleted it",
        isArchived: isArchivedInDefinition,
      };
      await service.save(edited, { userEdit: true });

      const roots = writtenRootProperties(client);
      expect(roots.length).toBeGreaterThan(0);
      for (const properties of roots) {
        expect(properties).not.toHaveProperty("isArchived");
      }
    }
  );

  it("a cold service saving without a prior load never clears isArchived", async () => {
    const { client, service } = setup(true);

    await service.save({
      externalId: BLUEPRINT_ID,
      name: "Brand new",
      createdBy: user,
      lastOpened: Date.now(),
      nonPDFFiles: [],
      ornateShapes: [],
      timeSeriesTags: [],
      ruleGroups: [],
      ruleBundles: [],
      shapeRuleGroups: {},
    });

    const roots = writtenRootProperties(client);
    expect(roots).toHaveLength(1);
    expect(roots[0]).not.toHaveProperty("isArchived");
  });
});
