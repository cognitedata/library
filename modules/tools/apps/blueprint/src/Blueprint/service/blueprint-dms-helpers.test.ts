import type {
  BlueprintRuleBindingInstance,
  BlueprintRuleOutputInstance,
} from "@/utils/cdf/blueprint-types";
import {
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_SPACE,
  CANVAS_SHAPE_VIEW,
} from "@/utils/cdf/blueprint-views";
import { describe, expect, it } from "vitest";
import {
  BLUEPRINT_RELATION_BINDINGS_META_KEY,
  BLUEPRINT_RULE_PAYLOAD_DELIM,
  assertResolvableBlueprintUser,
  bindingsToPropertyBindings,
  blueprintCommentViewPropertyPath,
  blueprintRuleBindingRuleFilterPath,
  blueprintRuleBundleConfigBlueprintFilterPath,
  blueprintRuleBundleConfigRuleBundleFilterPath,
  blueprintRuleBundleViewPropertyPath,
  blueprintRuleGroupConfigBlueprintFilterPath,
  blueprintRuleGroupViewPropertyPath,
  canvasShapeViewPropertyPath,
  decodeBlueprintRuleVisuals,
  dmsGraphQueryItems,
  enrichPropertyBindingsWithRelationMetadata,
  getBlueprintUserExternalId,
  isResolvableBlueprintUser,
  mergeRuleMetadataForDmsUpsert,
  resolveCreatedByUser,
  ruleFieldsFromDmsMetadata,
  ruleOutputFromTypedInstance,
  sameBlueprintUser,
} from "./blueprint-dms-helpers";

describe("blueprint-dms-helpers", () => {
  describe("dmsGraphQueryItems", () => {
    it("returns undefined for null and non-object", () => {
      expect(dmsGraphQueryItems(null)).toBeUndefined();
      expect(dmsGraphQueryItems(undefined)).toBeUndefined();
      expect(dmsGraphQueryItems("x")).toBeUndefined();
    });

    it("returns undefined when items missing or not object", () => {
      expect(dmsGraphQueryItems({})).toBeUndefined();
      expect(dmsGraphQueryItems({ items: null })).toBeUndefined();
      expect(dmsGraphQueryItems({ items: "bad" })).toBeUndefined();
    });

    it("returns items bag when valid", () => {
      const bag = { a: [1] };
      expect(dmsGraphQueryItems({ items: bag })).toBe(bag);
    });
  });

  describe("getBlueprintUserExternalId", () => {
    it("lowercases email", () => {
      expect(getBlueprintUserExternalId({ role: "editor", email: "User@Test.COM" })).toBe(
        "user@test.com"
      );
    });

    it("uses cdfUserExternalId when no email", () => {
      expect(getBlueprintUserExternalId({ role: "editor", cdfUserExternalId: "cdf-x" })).toBe(
        "cdf-x"
      );
    });

    it("uses uid when no email or cdf id", () => {
      expect(getBlueprintUserExternalId({ role: "editor", uid: "uid-9" })).toBe("uid-9");
    });

    it("falls back to unknown", () => {
      expect(getBlueprintUserExternalId({ role: "editor" })).toBe("unknown");
    });
  });

  describe("isResolvableBlueprintUser", () => {
    it("returns false when no identity fields are present", () => {
      expect(isResolvableBlueprintUser({ role: "editor" })).toBe(false);
    });

    it("returns true when email is present", () => {
      expect(isResolvableBlueprintUser({ role: "editor", email: "a@b.com" })).toBe(true);
    });
  });

  describe("assertResolvableBlueprintUser", () => {
    it("throws for unresolved user", () => {
      expect(() => assertResolvableBlueprintUser({ role: "editor" }, "save")).toThrow(
        "save: Cannot save blueprint without a resolvable user identity"
      );
    });
  });

  describe("resolveCreatedByUser", () => {
    it("uses fetched BlueprintUser when available", () => {
      expect(
        resolveCreatedByUser({ email: "owner@test.com", externalId: "owner@test.com" })
      ).toMatchObject({
        email: "owner@test.com",
        uid: "owner@test.com",
        cdfUserExternalId: "owner@test.com",
      });
    });

    it("falls back to createdBy relation externalId when user node is missing", () => {
      expect(resolveCreatedByUser(undefined, { externalId: "owner@test.com" })).toMatchObject({
        email: "owner@test.com",
        uid: "owner@test.com",
        cdfUserExternalId: "owner@test.com",
      });
    });

    it("uses fallback service user when relation and fetched user are missing", () => {
      expect(
        resolveCreatedByUser(undefined, undefined, {
          role: "editor",
          email: "creator@test.com",
        })
      ).toMatchObject({
        email: "creator@test.com",
        uid: "creator@test.com",
      });
    });

    it("returns unknown only when no identity is available", () => {
      expect(resolveCreatedByUser(undefined, undefined)).toEqual({
        email: "unknown",
        role: "viewer",
      });
    });
  });

  describe("decodeBlueprintRuleVisuals", () => {
    it("parses plain name without delimiter", () => {
      const r = decodeBlueprintRuleVisuals("  My Rule  ", undefined, undefined, undefined);
      expect(r.displayName).toBe("My Rule");
      expect(r.output).toEqual({});
      expect(r.isGradient).toBe(false);
    });

    it("uses storedOutput object with propertyBinding stripped from output", () => {
      const r = decodeBlueprintRuleVisuals(
        "Label",
        {
          fill: "#f00",
          propertyBinding: [
            { space: "s", view: "v", version: "1", property: "p", extractor: "CURRENT_VALUE" },
          ],
        },
        "gradient",
        "g1"
      );
      expect(r.propertyBinding).toHaveLength(1);
      expect(r.output).toEqual({ fill: "#f00" });
      expect(r.isGradient).toBe(true);
      expect(r.gradient).toBe("g1");
    });

    it("parses legacy name payload delimiter", () => {
      const payload = JSON.stringify({
        output: { stroke: "#00f" },
        ruleType: "gradient",
        displayName: "From JSON",
      });
      const name = `ignored${BLUEPRINT_RULE_PAYLOAD_DELIM}${payload}`;
      const r = decodeBlueprintRuleVisuals(name, undefined, undefined, undefined);
      expect(r.displayName).toBe("From JSON");
      expect(r.output).toEqual({ stroke: "#00f" });
      expect(r.isGradient).toBe(true);
    });
  });

  describe("path helpers", () => {
    it("canvasShapeViewPropertyPath", () => {
      expect(canvasShapeViewPropertyPath("parentShapeId")).toEqual([
        BLUEPRINT_SPACE,
        `${CANVAS_SHAPE_VIEW.externalId}/${CANVAS_SHAPE_VIEW.version}`,
        "parentShapeId",
      ]);
    });

    it("blueprintCommentViewPropertyPath", () => {
      expect(blueprintCommentViewPropertyPath("text")).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_COMMENT_VIEW.externalId}/${BLUEPRINT_COMMENT_VIEW.version}`,
        "text",
      ]);
      expect(blueprintCommentViewPropertyPath("text", BLUEPRINT_COMMENT_VIEW_V4)).toEqual([
        BLUEPRINT_SPACE,
        "BlueprintComment/v4",
        "text",
      ]);
    });

    it("blueprintRuleGroupViewPropertyPath", () => {
      expect(blueprintRuleGroupViewPropertyPath("name")).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_GROUP_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_VIEW.version}`,
        "name",
      ]);
    });

    it("blueprintRuleBundleViewPropertyPath", () => {
      expect(blueprintRuleBundleViewPropertyPath("displayOrder")).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_BUNDLE_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_VIEW.version}`,
        "displayOrder",
      ]);
    });

    it("blueprintRuleBindingRuleFilterPath", () => {
      expect(blueprintRuleBindingRuleFilterPath()).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_BINDING_VIEW.externalId}/${BLUEPRINT_RULE_BINDING_VIEW.version}`,
        "rule",
      ]);
    });

    it("blueprintRuleGroupConfigBlueprintFilterPath", () => {
      expect(blueprintRuleGroupConfigBlueprintFilterPath()).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version}`,
        "blueprint",
      ]);
    });

    it("blueprintRuleBundleConfigBlueprintFilterPath", () => {
      expect(blueprintRuleBundleConfigBlueprintFilterPath()).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version}`,
        "blueprint",
      ]);
    });

    it("blueprintRuleBundleConfigRuleBundleFilterPath", () => {
      expect(blueprintRuleBundleConfigRuleBundleFilterPath()).toEqual([
        BLUEPRINT_SPACE,
        `${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version}`,
        "ruleBundle",
      ]);
    });
  });

  describe("ruleOutputFromTypedInstance", () => {
    it("returns empty when undefined", () => {
      expect(ruleOutputFromTypedInstance(undefined)).toEqual({});
    });

    it("maps known fields", () => {
      expect(
        ruleOutputFromTypedInstance({
          fill: "red",
          strokeWidth: 2,
          text: "hi",
        } as BlueprintRuleOutputInstance)
      ).toMatchObject({ fill: "red", strokeWidth: 2, text: "hi" });
    });
  });

  describe("bindingsToPropertyBindings", () => {
    it("sorts by sortOrder and maps fields", () => {
      const bindings = [
        {
          viewSpace: "vs",
          viewExternalId: "ve",
          viewVersion: "v1",
          property: "p2",
          extractor: "METADATA",
          sortOrder: 10,
        },
        {
          viewSpace: "vs",
          viewExternalId: "ve",
          viewVersion: "v1",
          property: "p1",
          extractor: "NAME",
          sortOrder: 1,
        },
      ] as BlueprintRuleBindingInstance[];
      const out = bindingsToPropertyBindings(bindings);
      expect(out.map((x) => x.property)).toEqual(["p1", "p2"]);
      expect(out[0]).toMatchObject({
        space: "vs",
        view: "ve",
        version: "v1",
        property: "p1",
        extractor: "NAME",
      });
    });
  });

  describe("ruleFieldsFromDmsMetadata", () => {
    it("returns empty object for undefined or empty metadata", () => {
      expect(ruleFieldsFromDmsMetadata(undefined)).toEqual({});
      expect(ruleFieldsFromDmsMetadata({})).toEqual({});
    });

    it("maps ruleEnabled false to enabled field and strips the flag", () => {
      expect(ruleFieldsFromDmsMetadata({ ruleEnabled: "false", source: "import" })).toEqual({
        metadata: { source: "import" },
        enabled: false,
      });
    });

    it("keeps metadata without enabled when flag is not false", () => {
      expect(ruleFieldsFromDmsMetadata({ source: "manual" })).toEqual({
        metadata: { source: "manual" },
      });
    });
  });

  describe("decodeBlueprintRuleVisuals edge cases", () => {
    it("ignores invalid legacy JSON in name delimiter", () => {
      const name = `prefix${BLUEPRINT_RULE_PAYLOAD_DELIM}{not-json`;
      const r = decodeBlueprintRuleVisuals(name, undefined, undefined, undefined);
      expect(r.output).toEqual({});
      expect(r.isGradient).toBe(false);
    });

    it("extracts displayName from legacy name when storedOutput is present", () => {
      const payload = JSON.stringify({ displayName: "From legacy name" });
      const name = `ignored${BLUEPRINT_RULE_PAYLOAD_DELIM}${payload}`;
      const r = decodeBlueprintRuleVisuals(name, { fill: "#abc" }, undefined, undefined);
      expect(r.displayName).toBe("From legacy name");
      expect(r.output).toEqual({ fill: "#abc" });
    });
  });

  describe("enrichPropertyBindingsWithRelationMetadata edge cases", () => {
    it("returns bindings unchanged when metadata JSON is invalid", () => {
      const bindings = [
        { space: "s", view: "v", version: "1", property: "p", extractor: "CURRENT_VALUE" as const },
      ];
      const out = enrichPropertyBindingsWithRelationMetadata(bindings, {
        [BLUEPRINT_RELATION_BINDINGS_META_KEY]: "{bad-json",
      });
      expect(out).toEqual(bindings);
    });

    it("prefers relation entry with filter condition over legacy duplicate", () => {
      const bindings = [
        { space: "s", view: "v", version: "1", property: "p", extractor: "CURRENT_VALUE" as const },
      ];
      const meta = {
        [BLUEPRINT_RELATION_BINDINGS_META_KEY]: JSON.stringify([
          {
            property: "p",
            relationType: "reverse_direct",
            relationView: { space: "a", externalId: "Old", version: "v1" },
            relationLinkProperty: "asset",
          },
          {
            property: "p",
            relationType: "reverse_direct",
            relationView: { space: "b", externalId: "New", version: "v1" },
            relationLinkProperty: "asset",
            relationFilterCondition: { equals: { property: "status", value: "open" } },
          },
        ]),
      };
      const out = enrichPropertyBindingsWithRelationMetadata(bindings, meta);
      expect(out?.[0]?.relationView?.externalId).toBe("New");
    });
  });

  describe("mergeRuleMetadataForDmsUpsert edge cases", () => {
    it("returns undefined when rule has no metadata and is enabled", () => {
      const meta = mergeRuleMetadataForDmsUpsert({
        id: "r1",
        type: "single",
        expression: "x > 1",
        output: {},
        enabled: true,
      });
      expect(meta).toBeUndefined();
    });

    it("never writes the on/off switch, whether the rule is off or an old flag is still on it", () => {
      const off = mergeRuleMetadataForDmsUpsert({
        id: "r1",
        type: "single",
        expression: "x > 1",
        output: {},
        enabled: false,
      });
      expect(off).toBeUndefined();

      const withOldFlag = mergeRuleMetadataForDmsUpsert({
        id: "r1",
        type: "single",
        expression: "x > 1",
        output: {},
        enabled: false,
        metadata: { ruleEnabled: "false", basis: "manual" },
      });
      expect(withOldFlag).toEqual({ basis: "manual" });
    });
  });

  describe("relation binding metadata round-trip", () => {
    it("stores and restores relation fields via rule metadata", () => {
      const rule = {
        id: "rule-1",
        type: "single" as const,
        expression: "activities_count > 2",
        output: {},
        propertyBinding: [
          {
            space: "cdf_cdm",
            view: "CogniteAsset",
            version: "v1",
            property: "activities",
            extractor: "CURRENT_VALUE",
            relationType: "reverse_direct" as const,
            relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
            relationLinkProperty: "assets",
          },
        ],
      };
      const meta = mergeRuleMetadataForDmsUpsert(rule);
      expect(meta?.[BLUEPRINT_RELATION_BINDINGS_META_KEY]).toBeTruthy();
      const scalar = bindingsToPropertyBindings([
        {
          viewSpace: "cdf_cdm",
          viewExternalId: "CogniteAsset",
          viewVersion: "v1",
          property: "activities",
          extractor: "CURRENT_VALUE",
        } as BlueprintRuleBindingInstance,
      ]);
      const enriched = enrichPropertyBindingsWithRelationMetadata(scalar, meta);
      expect(enriched?.[0]?.relationType).toBe("reverse_direct");
      expect(enriched?.[0]?.relationView?.externalId).toBe("WorkOrder");
      expect(enriched?.[0]?.relationLinkProperty).toBe("assets");
    });
  });
});

describe("sameBlueprintUser", () => {
  it("matches an owner whose email differs only in case or padding, but not ids", () => {
    const token = { email: "jane.doe@example.com", role: "editor" } as const;
    expect(sameBlueprintUser(token, { email: "Jane.Doe@Example.com ", role: "viewer" })).toBe(true);
    expect(
      sameBlueprintUser(
        { uid: "abc", cdfUserExternalId: "user-1", role: "editor" },
        { uid: "ABC", cdfUserExternalId: "USER-1", role: "viewer" }
      )
    ).toBe(false);
    expect(sameBlueprintUser({ uid: "abc", role: "editor" }, { uid: "abc", role: "viewer" })).toBe(
      true
    );
  });

  it("never matches on empty values, and keeps different people apart", () => {
    expect(sameBlueprintUser({ email: "", role: "editor" }, { email: "", role: "viewer" })).toBe(
      false
    );
    expect(
      sameBlueprintUser({ email: "a@x.com", role: "editor" }, { email: "b@x.com", role: "viewer" })
    ).toBe(false);
  });
});
