import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import type Konva from "konva";
import type { Node as KonvaNode } from "konva/lib/Node";

/** Stable rule-eval / DMS shape key from exported ornate attrs (matches useRuleGroupEvaluation). */
export function ornateExportShapeRuleKey(
  attrs: { id?: string } | undefined,
  fallbackId?: string
): string {
  const fromAttrs = attrs?.id;
  if (fromAttrs != null && String(fromAttrs).trim() !== "") {
    return String(fromAttrs);
  }
  return fallbackId ?? "";
}

/** Canonical shape key for live Konva nodes — prefers attrs.id, falls back to node.id(). */
export function konvaNodeRuleKey(node: KonvaNode): string {
  const aid = (node.attrs as { id?: unknown }).id;
  if (aid != null && String(aid).trim() !== "") {
    return String(aid);
  }
  return String(node.id());
}

/**
 * Konva `#id` selectors treat `:` as special; diagram annotation ids include `mig:ann:…`.
 * Match by exact `id()` or persisted `attrs.id` (see CogniteOrnate.getNodeById).
 */
export function konvaNodeMatchesShapeKey(node: Konva.Node, idKey: string): boolean {
  if (!idKey || typeof node.id !== "function") return false;
  if (String(node.id()) === idKey) return true;
  const attrsId = (node.attrs as { id?: unknown } | undefined)?.id;
  return attrsId != null && String(attrsId) === idKey;
}

export function findKonvaNodeById(stage: Konva.Stage, id: string): Konva.Node | undefined {
  if (!id) return undefined;
  const hits = stage.find((node: Konva.Node) => konvaNodeMatchesShapeKey(node, id));
  return hits[0];
}

/** Prefer canonical key; fall back to Konva id when legacy data used node.id() only. */
export function ruleUiShapeKeyFromGroups(
  shapeRuleGroups: BlueprintDefinition["shapeRuleGroups"] | undefined,
  node: KonvaNode
): string {
  const canonical = konvaNodeRuleKey(node);
  const alt = String(node.id());
  const canonIds = shapeRuleGroups?.[canonical];
  if (canonIds?.length) return canonical;
  if (alt !== canonical && shapeRuleGroups?.[alt]?.length) return alt;
  return canonical;
}

export function lookupRuleGroupResults(
  results: Record<string, RuleOutput[]>,
  shapeKeyCandidates: readonly string[]
): RuleOutput[] | undefined {
  for (const key of shapeKeyCandidates) {
    if (!key) continue;
    const outputs = results[key];
    if (outputs?.length) return outputs;
  }
  return undefined;
}

/** All plausible eval keys for a shape (attrs.id vs Konva id vs shapeRuleGroups alias). */
export function ruleEvalShapeKeyCandidates(
  node: KonvaNode,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): string[] {
  const canonical = konvaNodeRuleKey(node);
  const konvaId = String(node.id());
  const keys: string[] = [canonical];
  if (konvaId !== canonical) keys.push(konvaId);
  const uiKey = shapeRuleGroups ? ruleUiShapeKeyFromGroups(shapeRuleGroups, node) : canonical;
  if (!keys.includes(uiKey)) keys.push(uiKey);
  return keys;
}

function parentAssetShapeKeyFromComposite(canonical: string): string | undefined {
  const match = canonical.match(/-shape-([0-9a-f-]+)$/i);
  return match?.[1];
}

function shapeKeyAliasesCanonical(canonical: string, key: string): boolean {
  if (!canonical || !key) return false;
  if (key === canonical) return true;
  if (key.startsWith(`${canonical}-`)) return true;
  if (key.endsWith(`-shape-${canonical}`)) return true;
  return false;
}

/**
 * Extends eval key candidates with persisted alias keys (e.g. annotation rects
 * `{parentId}-{annotationId}-shape-{parentId}`) so inspector eval lookup matches canvas results.
 */
export function expandRuleEvalShapeKeyCandidates(
  node: KonvaNode,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"],
  results?: Record<string, RuleOutput[]>
): string[] {
  const expanded = new Set(ruleEvalShapeKeyCandidates(node, shapeRuleGroups));
  const canonical = konvaNodeRuleKey(node);
  const parentKey = parentAssetShapeKeyFromComposite(canonical);
  if (parentKey) expanded.add(parentKey);
  for (const key of Object.keys(shapeRuleGroups ?? {})) {
    if (shapeKeyAliasesCanonical(canonical, key)) expanded.add(key);
  }
  for (const key of Object.keys(results ?? {})) {
    if (shapeKeyAliasesCanonical(canonical, key)) expanded.add(key);
  }
  return [...expanded];
}

/** Alias keys for a persisted shape id (annotation composite keys, shapeRuleGroups, binding cache). */
export function expandShapeKeyAliases(
  shapeKey: string,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"],
  bindingKeys?: string[]
): string[] {
  const expanded = new Set<string>([shapeKey]);
  const parentKey = parentAssetShapeKeyFromComposite(shapeKey);
  if (parentKey) expanded.add(parentKey);
  for (const key of Object.keys(shapeRuleGroups ?? {})) {
    if (shapeKeyAliasesCanonical(shapeKey, key)) expanded.add(key);
  }
  for (const key of bindingKeys ?? []) {
    if (shapeKeyAliasesCanonical(shapeKey, key)) expanded.add(key);
  }
  return [...expanded];
}

/** Resolve property binding values when fetch cache key differs from eval shape key. */
export function lookupPropertyBindingsForShape<V>(
  shapeKey: string,
  propertyBindingsByShape: Record<string, Record<string, V>> | undefined,
  shapeRuleGroups?: BlueprintDefinition["shapeRuleGroups"]
): Record<string, V> | undefined {
  if (!propertyBindingsByShape) return undefined;
  const direct = propertyBindingsByShape[shapeKey];
  if (direct && Object.keys(direct).length > 0) return direct;

  const bindingKeys = Object.keys(propertyBindingsByShape);
  const candidates = expandShapeKeyAliases(shapeKey, shapeRuleGroups, bindingKeys);
  for (const key of candidates) {
    if (key === shapeKey) continue;
    const vals = propertyBindingsByShape[key];
    if (vals && Object.keys(vals).length > 0) return vals;
  }
  return direct;
}

export function lookupRuleGroupResultsMerged(
  results: Record<string, RuleOutput[]>,
  shapeKeyCandidates: readonly string[]
): RuleOutput[] | undefined {
  const byId = new Map<string, RuleOutput>();
  for (const key of shapeKeyCandidates) {
    if (!key) continue;
    for (const output of results[key] ?? []) {
      if (output.id) byId.set(output.id, output);
    }
  }
  return byId.size > 0 ? [...byId.values()] : undefined;
}

export function findLatestEvalOutputs(
  evaluation: { shapeKey: string; output: RuleOutput[] }[] | undefined,
  shapeKeyCandidates: readonly string[]
): RuleOutput[] | undefined {
  if (!evaluation?.length) return undefined;
  for (const key of shapeKeyCandidates) {
    if (!key) continue;
    const row = evaluation.find((e) => e.shapeKey === key);
    if (row?.output?.length) return row.output;
  }
  return undefined;
}

/** Lookup rule outputs by shape id string (pinned cards) with Konva stage fallback. */
export function lookupRuleGroupResultsByShapeId(
  results: Record<string, RuleOutput[]>,
  shapeId: string,
  stage?: Konva.Stage | null
): RuleOutput[] | undefined {
  const direct = lookupRuleGroupResults(results, [shapeId]);
  if (direct) return direct;
  if (!stage || !shapeId) return undefined;
  const node = findKonvaNodeById(stage, shapeId);
  if (!node) return undefined;
  return lookupRuleGroupResults(results, ruleEvalShapeKeyCandidates(node));
}

/** Any per-shape evaluation record (values, outputs) by shape id, with the same key fallbacks. */
export function lookupShapeRecordByShapeId<T>(
  records: Readonly<Record<string, T>> | undefined,
  shapeId: string,
  stage?: Konva.Stage | null
): T | undefined {
  if (!records || !shapeId) return undefined;
  if (records[shapeId] !== undefined) return records[shapeId];
  const node = stage ? findKonvaNodeById(stage, shapeId) : undefined;
  if (!node) return undefined;
  for (const key of ruleEvalShapeKeyCandidates(node)) {
    if (key && records[key] !== undefined) return records[key];
  }
  return undefined;
}
