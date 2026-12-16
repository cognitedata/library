/**
 * The one way a rule group, a rule bundle and a rule (with its output and bindings) become DMS
 * items. The blueprint save and the Rule Library save both use it, so neither can drop a field
 * the other writes, and the library signature is this output too.
 */

import type { Rule, RuleBundle, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import type { ViewReference } from "@/utils/cdf";
import {
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { clampBlueprintNodeExternalId } from "./blueprint-dms-external-ids";
import { mergeRuleMetadataForDmsUpsert } from "./blueprint-dms-helpers";

export type RuleGraphUpsertItem = NonNullable<
  Parameters<CogniteClient["instances"]["upsert"]>[0]["items"]
>[number];

type NodeProperties = Record<string, unknown>;

const source = (view: ViewReference) => ({
  type: "view" as const,
  space: view.space,
  externalId: view.externalId,
  version: view.version,
});

function nodeItem(externalId: string, view: ViewReference, properties: NodeProperties) {
  return {
    instanceType: "node" as const,
    externalId,
    space: BLUEPRINT_SPACE,
    sources: [{ source: source(view), properties }],
  } as RuleGraphUpsertItem;
}

/** Drops `undefined` values so an absent field is absent in the item (and can be cleared). */
function defined(props: NodeProperties): NodeProperties {
  const out: NodeProperties = {};
  for (const [key, value] of Object.entries(props)) {
    if (value !== undefined) out[key] = value;
  }
  return out;
}

/** Preferred binding id: one per position, so a removed binding is a missing id, never a stale one. */
export function ruleBindingPreferredId(ruleId: string, index: number): string {
  return `${ruleId}_bind_${index}`;
}

export function ruleOutputPreferredId(ruleId: string): string {
  return `${ruleId}_output`;
}

export async function ruleBindingExternalId(ruleId: string, index: number): Promise<string> {
  return clampBlueprintNodeExternalId(
    ruleBindingPreferredId(ruleId, index),
    `${ruleId}\0bind\0${index}`
  );
}

export async function ruleOutputExternalId(ruleId: string): Promise<string> {
  return clampBlueprintNodeExternalId(ruleOutputPreferredId(ruleId), `${ruleId}\0output`);
}

/** The properties of a rule, its output and its bindings, before ids are fixed. */
export function ruleSubtreeParts(
  rule: Rule<RuleOutput>,
  index: number,
  options: { groupId: string; outputExternalId: string; createdBy?: string }
): { rule: NodeProperties; output: NodeProperties; bindings: NodeProperties[] } {
  const expression = rule.expression && rule.expression.trim() !== "" ? rule.expression : "true";
  const name =
    typeof rule.name === "string" && rule.name.trim() ? rule.name.trim() : `Rule ${index + 1}`;
  const out = rule.output ?? {};
  const metadata = mergeRuleMetadataForDmsUpsert(rule);
  return {
    rule: defined({
      name,
      expression,
      ...(options.createdBy !== undefined ? { createdBy: options.createdBy } : {}),
      ruleGroup: { space: BLUEPRINT_SPACE, externalId: options.groupId },
      ruleType: rule.type === "gradient" ? "gradient" : "single",
      output: {},
      outputTyped: { space: BLUEPRINT_SPACE, externalId: options.outputExternalId },
      // Position in the group is the order: no stored hint can collide with another rule's.
      priority: index,
      gradient: rule.gradient != null && rule.gradient !== "" ? rule.gradient : undefined,
      metadata,
    }),
    output: defined({
      fill: out.fill ?? undefined,
      stroke: out.stroke ?? undefined,
      strokeWidth: out.strokeWidth ?? undefined,
      text: out.text ?? undefined,
      gradient: out.gradient ?? undefined,
      colorScale: out.colorScale ?? undefined,
      colorDomain: out.colorDomain ?? undefined,
      gradientMin: out.gradientMin ?? undefined,
      gradientMax: out.gradientMax ?? undefined,
    }),
    bindings: (rule.propertyBinding ?? []).map((b, bi) =>
      defined({
        rule: { space: BLUEPRINT_SPACE, externalId: rule.id },
        viewSpace: b.space,
        viewExternalId: b.view,
        viewVersion: b.version,
        property: b.property,
        extractor: b.extractor,
        subExtractor: b.subExtractor ?? undefined,
        sortOrder: bi,
      })
    ),
  };
}

/** Output, bindings (`<rule>_bind_<i>`) and the rule node, in that order. */
export async function serializeRuleSubtree(
  rule: Rule<RuleOutput>,
  index: number,
  options: { groupId: string; createdBy?: string }
): Promise<RuleGraphUpsertItem[]> {
  const outputExternalId = await ruleOutputExternalId(rule.id);
  const parts = ruleSubtreeParts(rule, index, { ...options, outputExternalId });
  const items: RuleGraphUpsertItem[] = [
    nodeItem(outputExternalId, BLUEPRINT_RULE_OUTPUT_VIEW, parts.output),
  ];
  for (const [bi, props] of parts.bindings.entries()) {
    items.push(
      nodeItem(await ruleBindingExternalId(rule.id, bi), BLUEPRINT_RULE_BINDING_VIEW, props)
    );
  }
  items.push(nodeItem(rule.id, BLUEPRINT_RULE_VIEW, parts.rule));
  return items;
}

/** A rule group node. `tags` is always written, so clearing a group's tags reaches DMS. */
export function ruleGroupNodeProperties(
  group: Pick<RuleGroup, "name" | "tags">,
  options: { createdBy: string; isGlobal: boolean }
): NodeProperties {
  return {
    name: group.name,
    createdBy: options.createdBy,
    isGlobal: options.isGlobal,
    tags: [...(group.tags ?? [])],
  };
}

export function serializeRuleGroupNode(
  group: RuleGroup,
  options: { createdBy: string; isGlobal: boolean }
): RuleGraphUpsertItem {
  return nodeItem(group.id, BLUEPRINT_RULE_GROUP_VIEW, ruleGroupNodeProperties(group, options));
}

export function ruleBundleNodeProperties(
  bundle: Pick<RuleBundle, "name" | "description" | "bulkApply" | "tags">,
  options: { createdBy?: string; isGlobal: boolean }
): NodeProperties {
  return defined({
    name: bundle.name,
    description: bundle.description,
    createdBy: options.createdBy,
    bulkApply: bundle.bulkApply !== false,
    isGlobal: options.isGlobal,
    tags: [...(bundle.tags ?? [])],
  });
}

export function serializeRuleBundleNode(
  bundle: RuleBundle,
  options: { createdBy?: string; isGlobal: boolean }
): RuleGraphUpsertItem {
  return nodeItem(bundle.id, BLUEPRINT_RULE_BUNDLE_VIEW, ruleBundleNodeProperties(bundle, options));
}

/** The author written on library groups. */
export const LIBRARY_RULE_GROUP_AUTHOR = "system";

/**
 * What a library save of `group` writes, as one string: equal strings mean nothing to write.
 * Ids are the preferred ones (clamping only applies to ids over 256 characters).
 */
export function ruleGroupLibrarySignature(group: RuleGroup): string {
  return JSON.stringify({
    id: group.id,
    group: ruleGroupNodeProperties(group, { createdBy: LIBRARY_RULE_GROUP_AUTHOR, isGlobal: true }),
    rules: (group.rules ?? []).map((rule, index) => ({
      id: rule.id,
      ...ruleSubtreeParts(rule, index, {
        groupId: group.id,
        outputExternalId: ruleOutputPreferredId(rule.id),
      }),
    })),
  });
}
