/**
 * [REGRESSION] computeAffectedGroupIds returns null for bulk/no-tag groups
 *
 * History:
 * - Asset annotation rects were excluded from the toggle eval pass (7/45 shapes) because
 *   the toggled group was neither per-shape assigned nor in bulkApply bundles.
 * - Fix: computeAffectedGroupIds now returns null (full eval) for FILE_URL-assigned groups,
 *   no-tag generic groups, and bulk-apply bundle groups. (2026-07-08)
 *
 * LOCK: computeAffectedGroupIds MUST return null for:
 *   1. Groups assigned to a FILE_URL parent shape (affect all annotation rects via inheritance)
 *   2. No-tag generic groups (apply to all non-TS shapes)
 *   3. Groups in a bulkApply bundle (cascade to all diagram shapes)
 * Returning a non-null set for any of these causes 38+ asset shapes to be skipped on toggle.
 *
 * IMPORTANT: tests import the real function — do NOT re-implement the logic inline.
 */

import type { BlueprintDefinition } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import { computeAffectedGroupIds } from "../Blueprint/utils/rule-eval-sig-utils";

const GROUP_TAGGED = "group-tagged";
const GROUP_NO_TAG = "group-no-tag";
const GROUP_FILE_URL = "group-file-url";
const GROUP_BULK_BUNDLE = "group-bulk-bundle";
const BUNDLE_ID = "bundle-1";

function prevDisabled(groupId: string): string {
  return `${groupId}:0`;
}
function nowEnabled(groupId: string): string {
  return `${groupId}:1`;
}

describe("computeAffectedGroupIds — full eval required (null) for asset annotation rect cases", () => {
  it("returns null when toggled group is a no-tag generic group (applies to all non-TS shapes)", () => {
    const bp = {
      ruleGroups: [{ id: GROUP_NO_TAG, name: "Generic Asset Rules" }],
      ornateShapes: [],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(
      prevDisabled(GROUP_NO_TAG),
      nowEnabled(GROUP_NO_TAG),
      bp
    );
    expect(result).toBeNull();
  });

  it("returns null when toggled group is assigned to a FILE_URL parent shape", () => {
    const bp = {
      ruleGroups: [{ id: GROUP_FILE_URL, name: "Asset Rules", tags: ["asset"] }],
      ornateShapes: [{ attrs: { id: "file-1", type: "FILE_URL" } }],
      shapeRuleGroups: { "file-1": [GROUP_FILE_URL] },
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(
      prevDisabled(GROUP_FILE_URL),
      nowEnabled(GROUP_FILE_URL),
      bp
    );
    expect(result).toBeNull();
  });

  it("returns null when toggled group is in a bulkApply bundle", () => {
    const bp = {
      ruleGroups: [
        { id: GROUP_BULK_BUNDLE, name: "Bulk Asset Rules", tags: ["asset"], enabled: true },
      ],
      ruleBundles: [
        { id: BUNDLE_ID, bulkApply: true, enabled: true, ruleGroupIds: [GROUP_BULK_BUNDLE] },
      ],
      ornateShapes: [],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(
      prevDisabled(GROUP_BULK_BUNDLE),
      nowEnabled(GROUP_BULK_BUNDLE),
      bp
    );
    expect(result).toBeNull();
  });

  it("returns non-null set for a tagged group NOT in FILE_URL or bulkApply (per-shape assignment)", () => {
    const shapeKey = "shape-1";
    const bp = {
      ruleGroups: [{ id: GROUP_TAGGED, name: "Tagged Asset Rules", tags: ["asset"] }],
      ornateShapes: [],
      shapeRuleGroups: { [shapeKey]: [GROUP_TAGGED] },
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(
      prevDisabled(GROUP_TAGGED),
      nowEnabled(GROUP_TAGGED),
      bp
    );
    expect(result).not.toBeNull();
    expect(result?.has(GROUP_TAGGED)).toBe(true);
  });

  it("returns null when bundle toggle changes a no-tag group (via bundle ruleGroupIds)", () => {
    const prevSig = `${GROUP_NO_TAG}:0~${BUNDLE_ID}:0`;
    const newSig = `${GROUP_NO_TAG}:0~${BUNDLE_ID}:1`;

    const bp = {
      ruleGroups: [{ id: GROUP_NO_TAG, name: "Generic Asset Rules" }],
      ruleBundles: [
        { id: BUNDLE_ID, bulkApply: false, enabled: true, ruleGroupIds: [GROUP_NO_TAG] },
      ],
      ornateShapes: [],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(prevSig, newSig, bp);
    expect(result).toBeNull();
  });

  it("returns empty set when nothing changed between sigs", () => {
    const sig = nowEnabled(GROUP_TAGGED);
    const bp = {
      ruleGroups: [{ id: GROUP_TAGGED, name: "Tagged Rules", tags: ["asset"] }],
      ornateShapes: [],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    const result = computeAffectedGroupIds(sig, sig, bp);
    expect(result).not.toBeNull();
    expect(result?.size).toBe(0);
  });
});
