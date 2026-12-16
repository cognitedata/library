import { BlueprintDMSService } from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { applyDefaultEnableToBlueprint } from "@/Blueprint/utils/blueprint-load-utils";
import { reconcileToggleHierarchy } from "@/Blueprint/utils/rule-toggle-utils";
import { FakeDms } from "@/test-utils/fake-dms";
import { BP, makeService, richBlueprint } from "@/test-utils/save-fixtures";
import { beforeEach, describe, expect, it, vi } from "vitest";

// No retry waits: the code under test calls DMS through these wrappers.
vi.mock("@/utils/cdf/dms-concurrency", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/dms-concurrency")>();
  return {
    ...actual,
    withDmsRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
    withDmsLeafRetry: (_label: string, fn: () => Promise<unknown>) => fn(),
  };
});

/**
 * REGRESSION: importing rules from the Rule Library must leave every bundle, group, subgroup
 * (member group of a bundle) and rule disabled in the blueprint, whatever the library says.
 * A library group with an enabled rule used to come in switched on.
 */

const rule = (id: string, enabled?: boolean) => ({
  id,
  type: "single",
  expression: "x > 0",
  output: {},
  propertyBinding: [],
  ...(enabled === undefined ? {} : { enabled }),
});

const libGroup = (
  id: string,
  enabled: boolean | undefined,
  ruleEnabled: Array<boolean | undefined>
) =>
  ({
    id,
    name: id,
    isGlobal: true,
    ...(enabled === undefined ? {} : { enabled }),
    // "shared-rule" appears in two groups
    rules: [...ruleEnabled.map((e, i) => rule(`${id}-r${i}`, e)), rule("shared-rule", true)],
  }) as RuleGroup;

const libraryA = () => libGroup("lib-a", true, [true, false, undefined]);
const libraryB = () => libGroup("lib-b", undefined, [undefined, true]);

type Internals = {
  upsertRuleGroupBlueprintMembership: unknown;
  upsertRuleGroupBlueprintMembershipBatch: unknown;
  upsertRuleBundleBlueprintMembership: unknown;
  loadRuleGroupsFromNewGraph: unknown;
  loadRuleBundles: unknown;
  hydrateImportedBundleRowFromDms: unknown;
  assertBlueprintNotArchived: unknown;
};

function stubbedService(fake: FakeDms, groups: RuleGroup[]) {
  const service = makeService(fake);
  const internals = service as unknown as Internals;
  const memberships = vi.fn(async () => undefined);
  internals.upsertRuleGroupBlueprintMembership = memberships;
  internals.upsertRuleGroupBlueprintMembershipBatch = vi.fn(async () => undefined);
  internals.upsertRuleBundleBlueprintMembership = vi.fn(async () => undefined);
  internals.assertBlueprintNotArchived = vi.fn(async () => undefined);
  internals.loadRuleGroupsFromNewGraph = vi.fn(async () => groups);
  internals.loadRuleBundles = vi.fn(async () => []);
  internals.hydrateImportedBundleRowFromDms = vi.fn(
    async (id: string, _bp: string, order: number, ids: string[]): Promise<RuleBundle> => ({
      id,
      name: id,
      ruleGroupIds: ids,
      displayOrder: order,
      enabled: true,
    })
  );
  return { service, memberships };
}

function expectAllDisabled(
  def: Pick<BlueprintDefinition, "ruleGroups" | "ruleBundles">,
  ids: string[]
) {
  for (const id of ids) {
    const g = def.ruleGroups?.find((x) => x.id === id);
    expect(g, id).toBeDefined();
    expect(g?.enabled, `group ${id}`).toBe(false);
    for (const r of g?.rules ?? []) expect(r.enabled, `${id}/${r.id}`).toBe(false);
  }
  for (const b of def.ruleBundles ?? []) expect(b.enabled, `bundle ${b.id}`).toBe(false);
}

function afterRefetch(def: BlueprintDefinition) {
  // Same-blueprint refetch: server snapshot may still say "on", live state says "off".
  const server = {
    ...def,
    ruleGroups: def.ruleGroups?.map((g) => ({
      ...g,
      enabled: undefined,
      rules: g.rules.map((r) => ({ ...r, enabled: undefined })),
    })),
    ruleBundles: def.ruleBundles?.map((b) => ({ ...b, enabled: undefined })),
  } as BlueprintDefinition;
  const merged = applyDefaultEnableToBlueprint(server, def, false);
  return reconcileToggleHierarchy(merged.ruleGroups ?? [], merged.ruleBundles ?? []);
}

describe("importing rules leaves everything disabled", () => {
  let fake: FakeDms;
  beforeEach(() => {
    fake = new FakeDms();
    vi.restoreAllMocks();
  });

  it("group import: group and every rule off, library entry untouched, survives save and refetch", async () => {
    const lib = libraryA();
    vi.spyOn(BlueprintDMSService, "fetchGlobalRuleGroupFull").mockResolvedValue(lib);
    const { service, memberships } = stubbedService(fake, []);

    const groups = await service.importRuleGroupToBlueprint(BP, "lib-a", 0, []);
    expectAllDisabled({ ruleGroups: groups }, ["lib-a"]);
    // library entry is not mutated
    expect(lib.enabled).toBe(true);
    expect(lib.rules[0].enabled).toBe(true);
    // The membership config carries no on/off flag: on/off is never saved (the import starts off
    // in memory and in this user's view state).
    expect(memberships).toHaveBeenCalledWith(BP, "lib-a", 0);

    const def = richBlueprint({ ruleGroups: groups, ruleBundles: [] });
    const reconciled = afterRefetch(def);
    expectAllDisabled(reconciled, ["lib-a"]);
  });

  it("importing the same group twice and a rule id shared by two groups stays disabled", async () => {
    const fetch = vi.spyOn(BlueprintDMSService, "fetchGlobalRuleGroupFull");
    const { service } = stubbedService(fake, []);
    fetch.mockResolvedValueOnce(libraryA());
    const first = await service.importRuleGroupToBlueprint(BP, "lib-a", 0, []);
    fetch.mockResolvedValueOnce(libraryB());
    const second = await service.importRuleGroupToBlueprint(BP, "lib-b", 1, first);
    fetch.mockResolvedValueOnce(libraryA());
    const third = await service.importRuleGroupToBlueprint(BP, "lib-a", 2, second);
    expectAllDisabled({ ruleGroups: third }, ["lib-a", "lib-b"]);
    expectAllDisabled(afterRefetch(richBlueprint({ ruleGroups: third, ruleBundles: [] })), [
      "lib-a",
      "lib-b",
    ]);
  });

  it("bundle import: bundle, member groups (subgroups) and rules all off, through save and refetch", async () => {
    const { service } = stubbedService(fake, [libraryA(), libraryB()]);
    const { ruleGroups, ruleBundles } = await service.importRuleBundleToBlueprint(
      BP,
      "bundle-1",
      [],
      0,
      ["lib-a", "lib-b"],
      []
    );
    expect(ruleBundles.map((b) => b.id)).toEqual(["bundle-1"]);
    expectAllDisabled({ ruleGroups, ruleBundles }, ["lib-a", "lib-b"]);

    const def = richBlueprint({ ruleGroups, ruleBundles });
    expectAllDisabled(afterRefetch(def), ["lib-a", "lib-b"]);

    // Save payload: group and bundle config rows carry no on/off flag (it is never saved).
    await makeService(fake).save(def, { userEdit: true });
    const configs = fake
      .upsertedItems()
      .flatMap((i) => i.sources ?? [])
      .filter((s) => /RuleGroupConfig|RuleBundleConfig/.test(s.source.externalId));
    expect(configs.length).toBeGreaterThan(0);
    for (const c of configs) expect(c.properties).not.toHaveProperty("enabled");
  });

  it("refetch keeps the user's own enabled state for existing blueprint groups", () => {
    const live = richBlueprint({
      ruleGroups: [{ ...libraryA(), isGlobal: false, enabled: true }],
      ruleBundles: [],
    });
    const out = applyDefaultEnableToBlueprint(live, live, false);
    expect(out.ruleGroups?.[0].enabled).toBe(true);
  });
});
