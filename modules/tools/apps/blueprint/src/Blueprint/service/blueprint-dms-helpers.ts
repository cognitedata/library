/**
 * Pure helpers extracted from blueprint-dms.service for unit testing and reuse.
 */

import type { PropertyBinding, Rule, RuleOutput, User } from "@/Blueprint/typings";
import type { ViewReference } from "@/utils/cdf";
import type {
  BlueprintRuleBindingInstance,
  BlueprintRuleOutputInstance,
} from "@/utils/cdf/blueprint-types";
import {
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_SPACE,
  CANVAS_SHAPE_VIEW,
} from "@/utils/cdf/blueprint-views";

/** Nested `items` bag returned by `instances.query` for multi-part graph results */
export function dmsGraphQueryItems(res: unknown): Record<string, unknown> | undefined {
  if (res == null || typeof res !== "object") return undefined;
  const bag = (res as { items?: unknown }).items;
  return bag != null && typeof bag === "object" ? (bag as Record<string, unknown>) : undefined;
}

/**
 * Derives the canonical BlueprintUser external ID.
 * Uses email as primary source with lowercase normalization to prevent duplicates
 * from case variations (e.g. User@Cognite.com vs user@cognite.com).
 */
export const UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID = "unknown";

export function getBlueprintUserExternalId(user: User): string {
  const raw =
    user.email || user.cdfUserExternalId || user.uid || UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID;
  return raw.includes("@") ? raw.toLowerCase() : raw;
}

export function isResolvableBlueprintUser(user: User): boolean {
  return getBlueprintUserExternalId(user) !== UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID;
}

export function assertResolvableBlueprintUser(user: User, context?: string): void {
  if (!isResolvableBlueprintUser(user)) {
    const prefix = context ? `${context}: ` : "";
    throw new Error(
      `${prefix}Cannot save blueprint without a resolvable user identity (email, cdfUserExternalId, or uid)`
    );
  }
}

type CreatedByResolutionInput = {
  email?: string;
  externalId?: string;
  uid?: string;
  cdfUserExternalId?: string;
};

const normalizeEmail = (value: string | undefined): string => (value ?? "").trim().toLowerCase();

/** Emails differ only in case or padding between the token, CDF and saved nodes. */
export function sameEmail(a: string | undefined, b: string | undefined): boolean {
  const left = normalizeEmail(a);
  return left !== "" && left === normalizeEmail(b);
}

/** Ids stay exact: an owner match grants WRITE. */
export function sameBlueprintUser(a: User, b: User): boolean {
  return (
    (!!a.uid && a.uid === b.uid) ||
    sameEmail(a.email, b.email) ||
    (!!a.cdfUserExternalId && a.cdfUserExternalId === b.cdfUserExternalId)
  );
}

/**
 * Resolve blueprint owner for list/load paths.
 * Prefer fetched BlueprintUser data; fall back to createdBy relation externalId (canonical email).
 */
export function resolveCreatedByUser(
  createdByUser?: CreatedByResolutionInput,
  createdByRelation?: { externalId?: string },
  fallbackUser?: User
): User {
  if (createdByUser) {
    const extId =
      createdByUser.externalId ||
      createdByUser.cdfUserExternalId ||
      createdByUser.uid ||
      createdByUser.email;
    if (extId && extId !== UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID) {
      const email = createdByUser.email || extId;
      return {
        email,
        uid: extId,
        cdfUserExternalId: extId,
        role: "viewer" as const,
      };
    }
  }

  const relationId = createdByRelation?.externalId;
  if (relationId && relationId !== UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID) {
    return {
      email: relationId,
      uid: relationId,
      cdfUserExternalId: relationId,
      role: "viewer" as const,
    };
  }

  if (fallbackUser && isResolvableBlueprintUser(fallbackUser)) {
    const extId = getBlueprintUserExternalId(fallbackUser);
    return {
      email: fallbackUser.email || extId,
      uid: fallbackUser.uid || extId,
      cdfUserExternalId: fallbackUser.cdfUserExternalId || extId,
      role: fallbackUser.role ?? "viewer",
    };
  }

  return { email: UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID, role: "viewer" as const };
}

/**
 * Legacy: output / ruleType / gradient were packed into `name` after this delimiter.
 * Current: `name` holds the user-visible rule label; `output` / `ruleType` / `gradient`
 * are stored as separate view properties when BlueprintRule/v2 exposes them.
 */
export const BLUEPRINT_RULE_PAYLOAD_DELIM = "\n---bp_rule_v1---\n";

/**
 * Older versions saved a rule's on/off switch in BlueprintRule.metadata. It is view state now and
 * never written; the key is still read (and dropped from `Rule.metadata`) so old data loads clean.
 */
const BLUEPRINT_RULE_ENABLED_META_KEY = "ruleEnabled";

/** JSON array of relation binding extensions — DMS binding nodes lack relation fields. */
export const BLUEPRINT_RELATION_BINDINGS_META_KEY = "relationBindingsJson";

/** Strip persisted disabled-flag from metadata and map to Rule.enabled for the view model. */
export function ruleFieldsFromDmsMetadata(metadata: Record<string, string> | undefined): {
  metadata?: Record<string, string>;
  enabled?: boolean;
} {
  if (!metadata || Object.keys(metadata).length === 0) return {};
  const { [BLUEPRINT_RULE_ENABLED_META_KEY]: flag, ...rest } = metadata;
  const out: { metadata?: Record<string, string>; enabled?: boolean } = {};
  if (Object.keys(rest).length > 0) out.metadata = rest;
  if (flag === "false") out.enabled = false;
  return out;
}

function relationBindingsMetadataJson(rule: Rule<RuleOutput>): string | undefined {
  const relationBinds = (rule.propertyBinding ?? []).filter(
    (b) => b.relationType === "reverse_direct" && b.relationView && b.relationLinkProperty
  );
  if (!relationBinds.length) return undefined;
  return JSON.stringify(
    relationBinds.map((b) => ({
      property: b.property,
      relationType: b.relationType,
      relationView: b.relationView,
      relationLinkProperty: b.relationLinkProperty,
      ...(b.relationFilterBindings?.length
        ? { relationFilterBindings: b.relationFilterBindings }
        : {}),
      ...(b.relationFilterCondition ? { relationFilterCondition: b.relationFilterCondition } : {}),
    }))
  );
}

/** Restore relation fields stripped from BlueprintRuleBinding DMS nodes. */
export function enrichPropertyBindingsWithRelationMetadata(
  bindings: PropertyBinding[] | undefined,
  metadata: Record<string, string> | undefined
): PropertyBinding[] | undefined {
  if (!bindings?.length) return bindings;
  const raw = metadata?.[BLUEPRINT_RELATION_BINDINGS_META_KEY];
  if (!raw) return bindings;
  try {
    const extras = JSON.parse(raw) as Array<Partial<PropertyBinding> & { property: string }>;
    return bindings.map((b) => {
      const matches = extras.filter((e) => e.property === b.property);
      if (!matches.length) return b;
      // Prefer entry with relationFilterCondition over one without (handles legacy duplicate entries)
      const extra = matches.find((e) => e.relationFilterCondition) ?? matches[0];
      if (!extra?.relationType) return b;
      return { ...b, ...extra };
    });
  } catch {
    return bindings;
  }
}

/** Rule metadata for a DMS upsert: the user's metadata and the relation bindings, never the on/off switch. */
export function mergeRuleMetadataForDmsUpsert(
  rule: Rule<RuleOutput>
): Record<string, string> | undefined {
  const base = { ...(rule.metadata ?? {}) };
  delete base[BLUEPRINT_RULE_ENABLED_META_KEY];
  delete base[BLUEPRINT_RELATION_BINDINGS_META_KEY];
  const relationJson = relationBindingsMetadataJson(rule);
  if (relationJson) {
    base[BLUEPRINT_RELATION_BINDINGS_META_KEY] = relationJson;
  }
  return Object.keys(base).length > 0 ? base : undefined;
}

/**
 * Legacy + current decode paths for BlueprintRule visuals from DMS fields.
 */
export function decodeBlueprintRuleVisuals(
  name: string | undefined,
  storedOutput: unknown,
  storedRuleType: string | undefined,
  storedGradient: string | undefined
): {
  output: RuleOutput;
  propertyBinding?: PropertyBinding[];
  isGradient: boolean;
  gradient?: string;
  displayName?: string;
} {
  const plainName =
    name && !name.includes(BLUEPRINT_RULE_PAYLOAD_DELIM) ? name.trim() || undefined : undefined;

  if (storedOutput && typeof storedOutput === "object") {
    const storedOutputRecord = storedOutput as Record<string, unknown>;
    const propertyBinding = Array.isArray(storedOutputRecord.propertyBinding)
      ? (storedOutputRecord.propertyBinding as PropertyBinding[])
      : undefined;
    const { propertyBinding: _ignored, ...outputPayload } = storedOutputRecord;
    const output: RuleOutput = propertyBinding
      ? (outputPayload as RuleOutput)
      : (storedOutput as RuleOutput);
    let label = plainName;
    if (!label && name?.includes(BLUEPRINT_RULE_PAYLOAD_DELIM)) {
      try {
        const jsonPart = name.split(BLUEPRINT_RULE_PAYLOAD_DELIM).pop();
        const p = JSON.parse(jsonPart || "{}") as { displayName?: string };
        if (typeof p.displayName === "string" && p.displayName.trim()) {
          label = p.displayName.trim();
        }
      } catch {
        /* ignore */
      }
    }
    return {
      output,
      propertyBinding,
      isGradient: storedRuleType === "gradient",
      gradient: storedGradient,
      displayName: label,
    };
  }
  if (name?.includes(BLUEPRINT_RULE_PAYLOAD_DELIM)) {
    const jsonPart = name.split(BLUEPRINT_RULE_PAYLOAD_DELIM).pop();
    try {
      const p = JSON.parse(jsonPart || "{}") as {
        output?: RuleOutput;
        ruleType?: string;
        gradient?: string;
        displayName?: string;
        propertyBinding?: PropertyBinding[];
      };
      const out = (p.output && typeof p.output === "object" ? p.output : {}) as RuleOutput;
      const legacyLabel =
        typeof p.displayName === "string" && p.displayName.trim()
          ? p.displayName.trim()
          : plainName;
      return {
        output: out,
        propertyBinding: p.propertyBinding,
        isGradient: p.ruleType === "gradient",
        gradient: p.gradient ?? storedGradient,
        displayName: legacyLabel,
      };
    } catch {
      /* ignore */
    }
  }
  return {
    output: {},
    isGradient: false,
    displayName: plainName,
  };
}

export function blueprintRuleBindingRuleFilterPath(): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_BINDING_VIEW.externalId}/${BLUEPRINT_RULE_BINDING_VIEW.version}`,
    "rule",
  ];
}

export function blueprintRuleGroupConfigBlueprintFilterPath(): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version}`,
    "blueprint",
  ];
}

export function blueprintRuleBundleConfigBlueprintFilterPath(): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version}`,
    "blueprint",
  ];
}

export function blueprintRuleBundleConfigRuleBundleFilterPath(): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version}`,
    "ruleBundle",
  ];
}

export function blueprintRuleGroupViewPropertyPath(property: string): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_GROUP_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_VIEW.version}`,
    property,
  ];
}

export function blueprintRuleBundleViewPropertyPath(property: string): string[] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_BUNDLE_VIEW.externalId}/${BLUEPRINT_RULE_BUNDLE_VIEW.version}`,
    property,
  ];
}

export function ruleOutputFromTypedInstance(
  o: BlueprintRuleOutputInstance | undefined
): RuleOutput {
  if (!o) return {};
  return {
    fill: o.fill,
    stroke: o.stroke,
    strokeWidth: o.strokeWidth,
    text: o.text,
    gradient: o.gradient,
    colorScale: o.colorScale,
    colorDomain: o.colorDomain,
    gradientMin: o.gradientMin,
    gradientMax: o.gradientMax,
  };
}

export function bindingsToPropertyBindings(
  bindings: BlueprintRuleBindingInstance[]
): PropertyBinding[] {
  return [...bindings]
    .sort((a, b) => (a.sortOrder ?? 0) - (b.sortOrder ?? 0))
    .map((b) => ({
      space: String(b.viewSpace),
      view: String(b.viewExternalId),
      version: String(b.viewVersion),
      property: String(b.property),
      extractor: b.extractor as PropertyBinding["extractor"],
      subExtractor: b.subExtractor,
    }));
}

export function canvasShapeViewPropertyPath(property: string): string[] {
  return [
    BLUEPRINT_SPACE,
    `${CANVAS_SHAPE_VIEW.externalId}/${CANVAS_SHAPE_VIEW.version}`,
    property,
  ];
}

export function blueprintCommentViewPropertyPath(
  property: string,
  view: ViewReference = BLUEPRINT_COMMENT_VIEW
): string[] {
  return [BLUEPRINT_SPACE, `${view.externalId}/${view.version}`, property];
}

/** Entries of `all` that no edge in `explicit` backs: rule groups a load handed out by inheritance. */
export function onlyInheritedRuleGroups(
  all: Record<string, string[]> | undefined,
  explicit: Record<string, string[]> | undefined
): Record<string, string[]> {
  const inherited: Record<string, string[]> = {};
  for (const [shapeId, groupIds] of Object.entries(all ?? {})) {
    if (!explicit?.[shapeId]?.length && groupIds.length > 0) inherited[shapeId] = [...groupIds];
  }
  return inherited;
}

/**
 * Drops the entries that still hold exactly the groups a load inherited. A changed entry is the
 * user's assignment and stays.
 */
export function withoutInheritedRuleGroups(
  shapeRuleGroups: Record<string, string[]> | undefined,
  inherited: Record<string, string[]> | undefined
): Record<string, string[]> | undefined {
  if (!shapeRuleGroups || !inherited) return shapeRuleGroups;
  let result: Record<string, string[]> | undefined;
  for (const [shapeId, groupIds] of Object.entries(shapeRuleGroups)) {
    const loaded = inherited[shapeId];
    if (!loaded) continue;
    const same = loaded.length === groupIds.length && loaded.every((id) => groupIds.includes(id));
    if (!same) continue;
    result ??= { ...shapeRuleGroups };
    delete result[shapeId];
  }
  return result ?? shapeRuleGroups;
}
