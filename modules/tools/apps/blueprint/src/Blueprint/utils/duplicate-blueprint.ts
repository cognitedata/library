import { v4 as uuid } from "uuid";

import { withoutInheritedRuleGroups } from "@/Blueprint/service/blueprint-dms-helpers";
import type {
  AccessRight,
  AccessType,
  BlueprintDefinition,
  RuleBundle,
  RuleGroup,
  User,
} from "@/Blueprint/typings";

export type DuplicateBlueprintOptions = {
  externalId: string;
  name: string;
  visibility: AccessType;
  accessRights: AccessRight[];
  owner: User;
  /** Groups the source's load gave shapes by inheritance: they stay inherited in the copy. */
  inheritedRuleGroups?: Record<string, string[]>;
};

/** New id per old id, for the groups, rules and bundles the copy re-created. */
export type DuplicateIdMaps = {
  groups: Map<string, string>;
  rules: Map<string, string>;
  bundles: Map<string, string>;
};

/**
 * A copy of a blueprint under a new id. The blueprint's own rule groups, rules and bundles get new
 * ids (their ids are DMS externalIds, so sharing them would make both blueprints edit the same
 * rules); library groups and bundles stay linked by id, the way an import links them. Shape ids
 * stay as they are: their DMS ids already include the blueprint id. Comments are not part of the
 * definition, so they are not copied.
 */
export function duplicateBlueprintDefinition(
  source: BlueprintDefinition,
  options: DuplicateBlueprintOptions
): BlueprintDefinition {
  return duplicateBlueprintWithIds(source, options).definition;
}

/** `duplicateBlueprintDefinition`, plus which new id each re-created group, rule and bundle got. */
export function duplicateBlueprintWithIds(
  source: BlueprintDefinition,
  options: DuplicateBlueprintOptions
): { definition: BlueprintDefinition; ids: DuplicateIdMaps } {
  const groupIds = new Map<string, string>();
  const ruleIds = new Map<string, string>();
  const bundleIds = new Map<string, string>();
  const ruleGroups: RuleGroup[] = (source.ruleGroups ?? []).map((group) => {
    if (group.isGlobal === true) return group;
    const id = uuid();
    groupIds.set(group.id, id);
    return {
      ...group,
      id,
      rules: (group.rules ?? []).map((rule) => {
        const ruleId = uuid();
        ruleIds.set(rule.id, ruleId);
        return { ...rule, id: ruleId };
      }),
    };
  });
  const newGroupId = (id: string) => groupIds.get(id) ?? id;
  const keptGroupIds = new Set(ruleGroups.map((g) => g.id));

  const ruleBundles: RuleBundle[] = (source.ruleBundles ?? []).map((bundle) => {
    if (bundle.isGlobal === true) {
      // A library bundle's membership is shared; only keep members this copy actually has.
      return {
        ...bundle,
        ruleGroupIds: (bundle.ruleGroupIds ?? []).filter((id) => keptGroupIds.has(id)),
      };
    }
    const id = uuid();
    bundleIds.set(bundle.id, id);
    return {
      ...bundle,
      id,
      ruleGroupIds: (bundle.ruleGroupIds ?? []).map(newGroupId),
    };
  });

  // Only real assignments are copied; inherited groups are inherited again when the copy loads.
  const assigned =
    withoutInheritedRuleGroups(source.shapeRuleGroups, options.inheritedRuleGroups) ?? {};
  const shapeRuleGroups: Record<string, string[]> = {};
  for (const [shapeId, ids] of Object.entries(assigned)) {
    shapeRuleGroups[shapeId] = ids.map(newGroupId);
  }

  // A description that was the name (or empty) is the copy's name too.
  const description =
    !source.description || source.description === source.name ? options.name : source.description;

  const definition: BlueprintDefinition = {
    ...source,
    id: undefined,
    externalId: options.externalId,
    name: options.name,
    description,
    createdBy: options.owner,
    updatedBy: options.owner,
    lastOpened: Date.now(),
    isArchived: false,
    visibility: options.visibility,
    accessType: options.visibility,
    accessRights: options.accessRights,
    ruleGroups,
    ruleBundles,
    shapeRuleGroups,
  };
  return { definition, ids: { groups: groupIds, rules: ruleIds, bundles: bundleIds } };
}

export function defaultDuplicateName(name: string | undefined): string {
  return `Copy of ${name?.trim() || "Untitled Blueprint"}`;
}
