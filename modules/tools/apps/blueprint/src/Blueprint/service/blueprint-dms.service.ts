import { getLimits } from "@/app-config";
/**
 * Blueprint DMS Service
 *
 * Handles reading and writing blueprint configurations to/from
 * Cognite Data Modeling Service (DMS) using the new schema:
 * - Space: sp_blueprint_datamodel
 * - Views: DigitalBlueprint, BackgroundFile, CanvasShape, CanvasShapeAttribute, SmartTag, AccessRight
 * - Shared views: CDF_User, Creatable, CogniteRuleSet, CogniteRule, CogniteRuleOutput
 */

import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import type {
  AccessRight,
  AccessRightType,
  AccessType,
  BlueprintComment,
  BlueprintDefinition,
  BlueprintReference,
  NonPDFFile,
  Rule,
  RuleBundle,
  RuleGroup,
  RuleOutput,
  TimeSeriesTag,
  User,
} from "@/Blueprint/typings";
import {
  countFlatOrnateShapes,
  isIncompleteRuleGraphSave,
  isIncompleteShapeSave,
} from "@/Blueprint/utils/blueprint-load-utils";
import { canCommentWithAccess } from "@/Blueprint/utils/comment-access";
import {
  type CommentAnchor,
  hasCommentAnchor,
  resolveCommentAnchors,
} from "@/Blueprint/utils/comment-anchor";
import {
  isEphemeralOrnateExportShape,
  stripEphemeralOrnateExportNodes,
} from "@/Blueprint/utils/ephemeral-canvas-shapes";
import { extractFileUrlDisplayDimensions } from "@/Blueprint/utils/file-url-display-dimensions";
import {
  collectDiagramAnnotationRectIdsForSkip,
  inheritDiagramAnnotationShapeRuleGroups,
} from "@/Blueprint/utils/getBulkRuleGroupIds";
import { markMissingBlueprint } from "@/Blueprint/utils/pending-save/missing-blueprint";
import { resolveVisibility, visibilityAccessFields } from "@/Blueprint/utils/resolve-visibility";
import {
  byDisplayOrderThenId,
  orderLoadedRuleGraph,
  sortAndRenumberRules,
} from "@/Blueprint/utils/rule-graph-order";
import { disableImportedRuleGroup } from "@/Blueprint/utils/rule-toggle-utils";
import { sortSiblingsByZOrderAttr } from "@/ornate/arrange/z-order";
import { type OrnateExport, type OrnateShapeObject, flattenOrnateExport } from "@/ornate/ornate";
import type { OrnateShapeConfig } from "@/ornate/shapes/types";
import {
  type CDFNode,
  type ViewReference,
  assertCDFNode,
  assertCDFNodes,
  extractInstanceProps,
  optionalCDFNodeAt,
  paginateInstancesList,
} from "@/utils/cdf";
import type {
  AccessRightInstance,
  BackgroundFileInstance,
  BlueprintCommentInstance,
  BlueprintRuleBindingInstance,
  BlueprintRuleBundleConfigInstance,
  BlueprintRuleBundleInstance,
  BlueprintRuleGroupConfigInstance,
  BlueprintRuleGroupInstance,
  BlueprintRuleInstance,
  BlueprintRuleOutputInstance,
  CDFUserInstance,
  CanvasShapeInstance,
  DigitalBlueprintInstance,
  DirectRelation,
  SmartTagInstance,
} from "@/utils/cdf/blueprint-types";
import {
  ACCESS_RIGHT_VIEW,
  BACKGROUND_FILE_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
  BLUEPRINT_HAS_RULE_GROUP_EDGE,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  BUNDLE_HAS_RULE_GROUP_EDGE,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
  SHAPE_HAS_RULE_GROUP_EDGE,
  SMART_TAG_VIEW,
} from "@/utils/cdf/blueprint-views";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import {
  deleteInstancesResilient,
  runWithPool,
  sleep,
  withDmsLeafRetry,
  withDmsRetry,
} from "@/utils/cdf/dms-concurrency";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { createLogger } from "@/utils/logger";
import { perfSpan, timed } from "@/utils/perf";
import type { CogniteClient } from "@cognite/sdk";
import { v4 as uuid } from "uuid";
import {
  buildCanvasShapeDmsExternalId,
  clampBlueprintNodeExternalId,
  sha256HexPrefix,
} from "./blueprint-dms-external-ids";
import {
  UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID,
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
  enrichPropertyBindingsWithRelationMetadata,
  getBlueprintUserExternalId,
  isResolvableBlueprintUser,
  onlyInheritedRuleGroups,
  resolveCreatedByUser,
  ruleOutputFromTypedInstance,
  sameBlueprintUser,
  sameEmail,
  withoutInheritedRuleGroups,
} from "./blueprint-dms-helpers";
import { mergeTier1IntoOrnateAttrs, tier1ColumnsFromAttrs } from "./canvasShapeFilterFields";
import {
  BlueprintArchivedSaveError,
  BlueprintInRecentlyDeletedError,
  BlueprintSaveSkippedError,
  isBatchSizeError,
  isConcurrencyConflict,
  isRejectedRequest,
} from "./cdf-error-utils";
import { listAll, listEdges, src as viewSource } from "./dms-io";
import { resolveOrnateFileReference } from "./resolve-ornate-file-reference";
import {
  LIBRARY_RULE_GROUP_AUTHOR,
  ruleBundleNodeProperties,
  ruleGroupLibrarySignature,
  ruleOutputExternalId,
  serializeRuleBundleNode,
  serializeRuleGroupNode,
  serializeRuleSubtree,
} from "./rule-graph-serializer";
import {
  type BaselineItem,
  type ReconcileClears,
  type ReconcileDelete,
  blueprintOwnedDeletePredicate,
  loadedOnlyBaselineEntry,
  parseBaselineItem,
  planSaveReconcile,
  viewSourceKey,
  withNullClears,
} from "./save-reconcile";

/** Awaited page from `client.instances.list` (DMS nodes/edges). */
type DmsInstancesListPage = Awaited<ReturnType<CogniteClient["instances"]["list"]>>;

/** Items accepted by `client.instances.upsert` */
type InstancesUpsertItem = NonNullable<
  Parameters<CogniteClient["instances"]["upsert"]>[0]["items"]
>[number];

/** Filter accepted by `client.instances.list`. */
type InstancesListFilter = NonNullable<Parameters<CogniteClient["instances"]["list"]>[0]>["filter"];

/** Items accepted by `client.instances.delete` */
type InstancesDeleteArg = Parameters<CogniteClient["instances"]["delete"]>[0];
type InstancesDeleteItem = InstancesDeleteArg extends readonly (infer E)[]
  ? E
  : InstancesDeleteArg extends { items: readonly (infer E2)[] }
    ? E2
    : never;

/** Properties map on node upsert sources (SDK RawPropertyValueV3 values). */
type NodeUpsertProperties = NonNullable<
  NonNullable<
    Extract<InstancesUpsertItem, { instanceType: "node" }>["sources"]
  >[number]["properties"]
>;

/** SDK node upsert `properties` map; single assertion at persistence boundary. */
function toNodeUpsertProperties(props: Record<string, unknown>): NodeUpsertProperties {
  return props as NodeUpsertProperties;
}

/** Konva / ornate export shape used when flattening for DMS persistence */
interface OrnateExportShape {
  id?: string;
  className?: string;
  attrs?: Record<string, unknown>;
  children?: OrnateExportShape[];
}

const log = createLogger("blueprint-dms");

/** CDF hard limit on `DigitalBlueprint.shapes` direct-relation list length */

export type AccessRightsWithUserData = Array<AccessRightInstance & { userData?: CDFUserInstance }>;

/** Phase A (Progressive load): canvas + access + user — no rules. */
export type LoadCanvasPhaseResult =
  | { kind: "missing"; definition: BlueprintDefinition; reference: BlueprintReference }
  | {
      kind: "ok";
      blueprintProps: DigitalBlueprintInstance;
      smartTags: SmartTagInstance[];
      backgroundFiles: BackgroundFileInstance[];
      shapes: CanvasShapeInstance[];
      accessRights: AccessRightsWithUserData;
      createdByUser: CDFUserInstance | undefined;
    };

export type LoadCanvasPhaseOk = Extract<LoadCanvasPhaseResult, { kind: "ok" }>;

export type LoadRulesPhaseResult = {
  ruleGroups: RuleGroup[];
  ruleBundles: RuleBundle[];
  shapeRuleGroups: Record<string, string[]>;
};

const BLUEPRINT_SCHEMA_NODE_EXTERNAL_IDS = new Set<string>([
  BLUEPRINT_HAS_RULE_GROUP_EDGE.externalId,
  BLUEPRINT_HAS_RULE_BUNDLE_EDGE.externalId,
]);

export type BlueprintSaveOptions = {
  /** Bypass dirty filtering and upsert every generated item (escape hatch / first full sync). */
  forceFullSave?: boolean;
  /**
   * The save carries a change the user made. Only then does a save that writes something move
   * "Last edited"; opening, hydration and cleanup saves leave it alone. Callers can also use
   * `markUserEdit`, which survives save coalescing.
   */
  userEdit?: boolean;
  /**
   * Brand-new blueprint created with a fresh client-minted ID (e.g. duplicate).
   * Skips rule graph and canvas shape sync lookups and the incomplete-export shape listing guard.
   */
  newBlueprint?: boolean;
};

export type BlueprintDeleteOptions = {
  /** Roll back a failed duplicate save: skip Recently deleted and ownership guards. */
  discardFailedCopy?: boolean;
};

/** A canvas shape DMS refused; the rest of the save went through. */
export type RejectedShape = { ornateShapeId: string; message: string };

export type SaveBlueprintCommentInput = {
  blueprintExternalId: string;
  shapeId: string | null;
  parentCommentExternalId: string | null;
  text: string;
  authorEmail: string;
  mentionedEmails: string[];
  /** The commented shape's link and sheet; stored once BlueprintComment v4 is deployed. */
  anchor?: CommentAnchor;
};

/** An oversized shape config the builder referenced; uploaded only if its shape is written. */
type ShapeConfigFile = {
  externalId: string;
  content: string;
  blueprintExternalId: string;
  shapeExternalId: string;
};

/** Reference stored in `CanvasShape.shapeConfig` when the config lives in a CDF file. */
type ShapeConfigFileRef = {
  configFileExternalId: string;
  configFileSize?: number;
  configFileHash?: string;
};

type ShapeNodeCacheEntry = {
  nodes: InstancesUpsertItem[];
  refs: DirectRelation[];
  /** CanvasShape externalId → ornate id, for reporting rejected shapes. */
  ids: [string, string][];
  /** Config files the nodes reference (content-addressed ids). */
  files: ShapeConfigFile[];
};

/** Options of the node builder. It never reads or writes CDF; `save` does that afterwards. */
type BuildNodesOptions = {
  /** The node already exists (an existing blueprint keeps its `createdBy`). */
  knownToExist: boolean;
  /** Building the baseline of what a load just read: shape configs keep their stored file. */
  prime?: boolean;
};

const SHAPE_CONFIG_FILE_PREFIX = "bp_shapeconfig_";

/** Stable JSON (sorted keys) so the same config always hashes the same. */
function canonicalJson(value: unknown): string {
  const canon = (v: unknown): unknown => {
    if (Array.isArray(v)) return v.map(canon);
    if (v !== null && typeof v === "object") {
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(v as Record<string, unknown>).sort()) {
        const inner = (v as Record<string, unknown>)[key];
        if (inner !== undefined) out[key] = canon(inner);
      }
      return out;
    }
    return v;
  };
  return JSON.stringify(canon(value));
}

function shapeConfigFileRefOf(value: unknown): ShapeConfigFileRef | undefined {
  if (!value || typeof value !== "object") return undefined;
  const ext = (value as { configFileExternalId?: unknown }).configFileExternalId;
  return typeof ext === "string" && ext.length > 0 ? (value as ShapeConfigFileRef) : undefined;
}

/** Ids of CDF files that are missing (`error.missing`), when the API says which. */
function missingFileExternalIds(error: unknown): string[] {
  const missing = (error as { missing?: unknown })?.missing;
  if (!Array.isArray(missing)) return [];
  return missing
    .map((m) => (m as { externalId?: unknown })?.externalId)
    .filter((id): id is string => typeof id === "string");
}

/**
 * A rule as read from DMS: its node, typed output and bindings. The blueprint loader and the Rule
 * Library reader both use this, so a rule reads the same wherever it is opened.
 */
function ruleFromDmsRow(row: {
  id: string;
  r: BlueprintRuleInstance;
  ruleIndex: number;
  typedRef?: DirectRelation;
  outProps?: BlueprintRuleOutputInstance;
  binds?: BlueprintRuleBindingInstance[];
}): Rule<RuleOutput> {
  const { id, r, ruleIndex, outProps } = row;
  const output = ruleOutputFromTypedInstance(outProps);
  const binds = [...(row.binds ?? [])].sort((a, b) => (a.sortOrder ?? 0) - (b.sortOrder ?? 0));
  const propertyBinding = enrichPropertyBindingsWithRelationMetadata(
    binds.length ? bindingsToPropertyBindings(binds) : undefined,
    r.metadata
  );
  const ruleLabel = (typeof r.name === "string" ? r.name.trim() : "") || `Rule ${ruleIndex + 1}`;
  const isGradient = r.ruleType === "gradient";
  const gradientVal = r.gradient;
  const metadata = r.metadata && Object.keys(r.metadata).length > 0 ? r.metadata : undefined;
  return {
    id,
    name: ruleLabel,
    type: isGradient ? "gradient" : "single",
    expression: r.expression || "",
    ...(isGradient && gradientVal ? { gradient: gradientVal } : {}),
    output,
    propertyBinding,
    ...(metadata ? { metadata } : {}),
    ...(typeof r.priority === "number" && !Number.isNaN(r.priority)
      ? { priority: r.priority }
      : {}),
  } as Rule<RuleOutput>;
}

/** Which rule groups or bundles DMS last said are library entries, and which are a blueprint's own. */
class OwnershipRegistry {
  private library = new Set<string>();
  private local = new Set<string>();

  remember(id: string, isGlobal: boolean): void {
    (isGlobal ? this.library : this.local).add(id);
    (isGlobal ? this.local : this.library).delete(id);
  }

  known(id: string): "library" | "local" | undefined {
    if (this.library.has(id)) return "library";
    if (this.local.has(id)) return "local";
    return undefined;
  }
}

/**
 * Whether a blueprint save treats a group or bundle as a library entry, and so never writes its
 * node (or, for a group, its rules). Only a superuser changes ownership, as an explicit migration;
 * for anyone else what DMS last said wins over the flag in the definition.
 */
function isLibraryOwned(
  flag: boolean | undefined,
  known: "library" | "local" | undefined,
  superuser: boolean
): boolean {
  if (superuser) return flag === true;
  if (known) return known === "library";
  return flag === true;
}

/** Deletes the CanvasShape nodes (and edges) a save made obsolete, except `keep` (`space:externalId`). */
type ShapeRemoval = (keep: ReadonlySet<string>) => Promise<void>;

const isBadRequest = (error: unknown): boolean =>
  !!error &&
  typeof error === "object" &&
  (error as { status?: unknown }).status === 400 &&
  !isConcurrencyConflict(error);

const IS_ARCHIVED_PATH = [
  DIGITAL_BLUEPRINT_VIEW.space,
  `${DIGITAL_BLUEPRINT_VIEW.externalId}/${DIGITAL_BLUEPRINT_VIEW.version}`,
  "isArchived",
];

/** Blueprints saved before Recently deleted existed have no `isArchived`: they are not deleted. */
const NOT_ARCHIVED_FILTER = {
  or: [
    { not: { exists: { property: IS_ARCHIVED_PATH } } },
    { equals: { property: IS_ARCHIVED_PATH, value: false } },
  ],
};

const ARCHIVED_FILTER = { equals: { property: IS_ARCHIVED_PATH, value: true } };

/** A comment and the shape (Konva id) it is anchored to. */
type CommentShapeRef = DirectRelation & {
  shapeId: string | null;
};

/** BlueprintComment v4 properties that keep a comment recoverable after its shape or blueprint is gone. */
function commentContextProperties(context: {
  anchor?: CommentAnchor;
  blueprintName?: string;
  archivedAt?: string;
}): Record<string, unknown> {
  const { anchor, blueprintName, archivedAt } = context;
  return {
    ...(anchor?.linkedResource
      ? {
          linkedResourceExternalId: anchor.linkedResource.externalId,
          linkedResourceSpace: anchor.linkedResource.space ?? null,
          linkedResourceType: anchor.linkedResource.type,
        }
      : {}),
    ...(anchor?.sheetFile ? { sheetFile: anchor.sheetFile } : {}),
    ...(blueprintName ? { blueprintName } : {}),
    ...(archivedAt ? { archivedAt } : {}),
  };
}

function withoutSheetFile(properties: Record<string, unknown>): Record<string, unknown> {
  const { sheetFile: _sheetFile, ...rest } = properties;
  return rest;
}

async function ruleGroupLinkIds(
  blueprintExternalId: string,
  ruleGroupId: string
): Promise<{ configExtId: string; edgeExtId: string }> {
  const [configExtId, edgeExtId] = await Promise.all([
    clampBlueprintNodeExternalId(
      `${blueprintExternalId}_rgcfg_${ruleGroupId}`,
      `${blueprintExternalId}\0rgcfg\0${ruleGroupId}`
    ),
    clampBlueprintNodeExternalId(
      `${blueprintExternalId}_hasRuleGroup_${ruleGroupId}`,
      `${blueprintExternalId}\0hasRuleGroup\0${ruleGroupId}`
    ),
  ]);
  return { configExtId, edgeExtId };
}

type ReadRulesOptions = {
  onBindingRead?: (bindingNode: unknown, ruleId: string) => void;
  onBindingsFailed?: () => void;
};

type ReadRulesResult = {
  rulesByGroup: Map<string, Rule<RuleOutput>[]>;
  readOkByGroup: Map<string, boolean>;
};

const READ_RULES_GROUP_CHUNK = 100;
const READ_RULES_OUTPUT_CHUNK = 100;
const READ_RULES_BINDING_CHUNK = 200;

async function readRules(
  client: CogniteClient,
  groupIds: string[],
  opts?: ReadRulesOptions
): Promise<ReadRulesResult> {
  const rulesByGroup = new Map<string, Rule<RuleOutput>[]>();
  const readOkByGroup = new Map<string, boolean>();
  const uniqueGroupIds = Array.from(new Set(groupIds));
  if (uniqueGroupIds.length === 0) {
    return { rulesByGroup, readOkByGroup };
  }

  const ruleGroupPath = [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_RULE_VIEW.externalId}/${BLUEPRINT_RULE_VIEW.version}`,
    "ruleGroup",
  ];
  const rawByGroup = new Map<string, CDFNode[]>();

  for (let i = 0; i < uniqueGroupIds.length; i += READ_RULES_GROUP_CHUNK) {
    const chunk = uniqueGroupIds.slice(i, i + READ_RULES_GROUP_CHUNK);
    const values = chunk.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id }));
    try {
      const items = await paginateInstancesList((cursor) =>
        withDmsLeafRetry("list rules for ruleGroups", () =>
          client.instances.list({
            instanceType: "node",
            sources: [{ source: viewSource(BLUEPRINT_RULE_VIEW) }],
            filter:
              values.length === 1
                ? { equals: { property: ruleGroupPath, value: values[0] } }
                : { in: { property: ruleGroupPath, values } },
            limit: 1000,
            cursor,
          })
        )
      );
      for (const gid of chunk) {
        readOkByGroup.set(gid, true);
      }
      for (const rawNode of items) {
        const node = assertCDFNode(rawNode);
        const r = extractInstanceProps<BlueprintRuleInstance>(node, BLUEPRINT_RULE_VIEW);
        const gid = r.ruleGroup?.externalId;
        if (!gid) continue;
        const list = rawByGroup.get(gid);
        if (list) list.push(node);
        else rawByGroup.set(gid, [node]);
      }
    } catch (error) {
      log.warn("[BlueprintDMSService] readRules: list rules failed", error);
      for (const gid of chunk) {
        readOkByGroup.set(gid, false);
      }
    }
  }

  type ParsedRow = {
    id: string;
    ruleIndex: number;
    r: BlueprintRuleInstance;
    typedRef?: DirectRelation;
  };
  const parsedByGroup: Array<{ groupId: string; rows: ParsedRow[] }> = [];
  for (const gid of uniqueGroupIds) {
    const nodes = rawByGroup.get(gid) ?? [];
    const rows: ParsedRow[] = nodes.flatMap((node, ruleIndex) => {
      const id = (node as { externalId?: string }).externalId;
      if (!id) return [];
      const r = extractInstanceProps<BlueprintRuleInstance>(node, BLUEPRINT_RULE_VIEW);
      return [{ id, ruleIndex, r, typedRef: r.outputTyped as DirectRelation | undefined }];
    });
    rows.sort((a, b) => {
      const pa = a.r.priority ?? Number.POSITIVE_INFINITY;
      const pb = b.r.priority ?? Number.POSITIVE_INFINITY;
      if (pa !== pb) return pa - pb;
      return a.ruleIndex - b.ruleIndex;
    });
    parsedByGroup.push({ groupId: gid, rows });
  }

  const allRows = parsedByGroup.flatMap((g) => g.rows);
  const outputNodeKey = (space: string, externalId: string) => `${space}:${externalId}`;
  const outputSpace = (ref: DirectRelation) =>
    ref.space && String(ref.space).length > 0 ? String(ref.space) : BLUEPRINT_SPACE;
  const uniqueOutputRefs = new Map<string, { space: string; externalId: string }>();
  for (const p of allRows) {
    if (p.typedRef?.externalId) {
      const space = outputSpace(p.typedRef);
      const ext = String(p.typedRef.externalId);
      const key = outputNodeKey(space, ext);
      if (!uniqueOutputRefs.has(key)) {
        uniqueOutputRefs.set(key, { space, externalId: ext });
      }
    }
  }

  const typedRuleRefs = allRows
    .filter((p) => p.typedRef?.externalId)
    .map((p) => ({ space: BLUEPRINT_SPACE, externalId: p.id }))
    .filter((ref, idx, arr) => arr.findIndex((x) => x.externalId === ref.externalId) === idx);
  const bindingPath = blueprintRuleBindingRuleFilterPath();

  const [outputPropsByKey, bindingsByRuleExtId] = await Promise.all([
    (async (): Promise<Map<string, BlueprintRuleOutputInstance>> => {
      const map = new Map<string, BlueprintRuleOutputInstance>();
      const refs = [...uniqueOutputRefs.values()];
      for (let c = 0; c < refs.length; c += READ_RULES_OUTPUT_CHUNK) {
        const chunk = refs.slice(c, c + READ_RULES_OUTPUT_CHUNK);
        if (chunk.length === 0) continue;
        try {
          const outRes = await withDmsLeafRetry(
            `retrieve rule outputs ${c / READ_RULES_OUTPUT_CHUNK + 1}`,
            () =>
              client.instances.retrieve({
                sources: [{ source: viewSource(BLUEPRINT_RULE_OUTPUT_VIEW) }],
                items: chunk.map((item) => ({
                  instanceType: "node" as const,
                  externalId: item.externalId,
                  space: item.space,
                })),
              })
          );
          for (const outNode of outRes.items || []) {
            const props = extractInstanceProps<BlueprintRuleOutputInstance>(
              assertCDFNode(outNode),
              BLUEPRINT_RULE_OUTPUT_VIEW
            );
            const nodeSpace =
              (outNode as { space?: string }).space &&
              String((outNode as { space?: string }).space).length > 0
                ? String((outNode as { space?: string }).space)
                : BLUEPRINT_SPACE;
            map.set(outputNodeKey(nodeSpace, String(props.externalId)), props);
          }
        } catch (err) {
          log.warn("[BlueprintDMSService] readRules: output retrieve failed", err);
        }
      }
      return map;
    })(),
    (async (): Promise<Map<string, BlueprintRuleBindingInstance[]>> => {
      const map = new Map<string, BlueprintRuleBindingInstance[]>();
      for (let t = 0; t < typedRuleRefs.length; t += READ_RULES_BINDING_CHUNK) {
        const part = typedRuleRefs.slice(t, t + READ_RULES_BINDING_CHUNK);
        if (part.length === 0) break;
        try {
          const items = await paginateInstancesList((cursor) =>
            withDmsLeafRetry("list bindings for rules batch", () =>
              client.instances.list({
                instanceType: "node",
                sources: [{ source: viewSource(BLUEPRINT_RULE_BINDING_VIEW) }],
                filter: { in: { property: bindingPath, values: part } },
                limit: 1000,
                cursor,
              })
            )
          );
          for (const bn of items) {
            const inst = extractInstanceProps<BlueprintRuleBindingInstance>(
              assertCDFNode(bn),
              BLUEPRINT_RULE_BINDING_VIEW
            );
            const rid = inst.rule?.externalId;
            if (!rid) continue;
            const listB = map.get(rid);
            if (listB) listB.push(inst);
            else map.set(rid, [inst]);
            opts?.onBindingRead?.(bn, rid);
          }
        } catch {
          opts?.onBindingsFailed?.();
        }
      }
      for (const listB of map.values()) {
        listB.sort((a, b) => (a.sortOrder ?? 0) - (b.sortOrder ?? 0));
      }
      return map;
    })(),
  ]);

  for (const { groupId, rows } of parsedByGroup) {
    rulesByGroup.set(
      groupId,
      rows.map(({ id, r, ruleIndex, typedRef }) =>
        ruleFromDmsRow({
          id,
          r,
          ruleIndex,
          typedRef,
          outProps: typedRef?.externalId
            ? outputPropsByKey.get(
                outputNodeKey(outputSpace(typedRef), String(typedRef.externalId))
              )
            : undefined,
          binds: bindingsByRuleExtId.get(id),
        })
      )
    );
  }

  return { rulesByGroup, readOkByGroup };
}

export class BlueprintDMSService {
  private client: CogniteClient;
  private user: User;
  /** Last successful canvas shapes per blueprint (used when a reload hits transient DMS errors). */
  private lastCanvasShapesByBlueprintId = new Map<string, CanvasShapeInstance[]>();
  /** Per-session cache of user node lookups to avoid N×retrieve on every save. */
  private userNodeCacheByEmail = new Map<string, DirectRelation>();
  /**
   * One in-flight save per blueprint id. Prevents 409 conflicts when the page and
   * RuleGroupsDrawer (or auto-save) call `save()` concurrently with the same nodes.
   */
  private saveTailByBlueprintId = new Map<string, Promise<unknown>>();
  /**
   * Latest blueprint passed to `save()` per blueprint id. Queued runs read this so
   * `syncRuleGraphBeforeSave` uses the newest rule/bundle lists — otherwise an older
   * queued save (e.g. auto-save with empty `ruleBundles`) can run after import and
   * unlink bundles/groups that were just attached in DMS.
   */
  private latestSaveIntentByBlueprintId = new Map<string, BlueprintDefinition>();
  private static readonly MAX_LAST_SAVED_BLUEPRINT_BASELINES = 5;
  /** Serialized upsert items from the last successful save per blueprint (`space:externalId` → JSON), keeping 5 MRU. */
  private lastSavedItemMap = new Map<string, Map<string, string>>();
  /** Known rule IDs per group for a blueprint from load or successful save: blueprintExternalId -> Map<ruleGroupId, Set<ruleId>> */
  private lastSavedRuleIdsByBlueprintAndGroup = new Map<string, Map<string, Set<string>>>();
  /**
   * Deletes the last save could not carry out (a rule dropped from a library group, a group whose
   * rules could not be listed). The drawer reads them after its save to tell the user.
   */
  private unconfirmedDeletesByBlueprintId = new Map<string, { ruleIds: Set<string> }>();
  /** Groups whose DMS rule list failed in a save; left out of the baseline so the next save checks them again. */
  private uncheckedRuleGroupIdsByBlueprint = new Map<string, Set<string>>();

  private rememberSavedItemMap(blueprintExternalId: string, itemMap: Map<string, string>): void {
    this.lastSavedItemMap.delete(blueprintExternalId);
    this.lastSavedItemMap.set(blueprintExternalId, itemMap);
    if (this.lastSavedItemMap.size > BlueprintDMSService.MAX_LAST_SAVED_BLUEPRINT_BASELINES) {
      const oldestKey = this.lastSavedItemMap.keys().next().value;
      if (oldestKey !== undefined) {
        this.lastSavedItemMap.delete(oldestKey);
      }
    }
  }

  private getSavedItemMap(blueprintExternalId: string): Map<string, string> | undefined {
    const existing = this.lastSavedItemMap.get(blueprintExternalId);
    if (existing) {
      this.lastSavedItemMap.delete(blueprintExternalId);
      this.lastSavedItemMap.set(blueprintExternalId, existing);
    }
    return existing;
  }

  private rememberSavedRuleIdsForBlueprint(
    blueprintExternalId: string,
    ruleGroups: RuleGroup[]
  ): void {
    const unchecked = this.uncheckedRuleGroupIdsByBlueprint.get(blueprintExternalId);
    const groupMap = new Map<string, Set<string>>();
    for (const rg of ruleGroups) {
      // Empty groups are never pruned on save, so DMS may still hold rules they no longer list.
      if (rg.id && rg.rules && rg.rules.length > 0 && !unchecked?.has(rg.id)) {
        groupMap.set(rg.id, new Set(rg.rules.map((r) => r.id)));
      }
    }
    this.lastSavedRuleIdsByBlueprintAndGroup.set(blueprintExternalId, groupMap);
  }
  /**
   * Serialized global rule-group content (`groupId` → JSON) from the last persist/load.
   * Global rule groups are library definitions edited elsewhere; re-persisting all of them on
   * every blueprint save was the dominant save cost (one list + one upsert per group, serialized
   * through the DMS semaphore). Skip groups whose content is byte-identical to this snapshot.
   */
  private lastSavedGlobalRuleGroupMap = new Map<string, string>();
  /** Ornate shape ids from the last load/save — used for delta DMS deletes on user removal. */
  private lastSavedOrnateShapeIdsByBlueprintId = new Map<string, Set<string>>();
  /** Shape tree of the last load/save (5 MRU): the data of shapes a later save deletes. */
  private lastSavedOrnateShapesByBlueprintId = new Map<string, OrnateExportShape[]>();
  /**
   * Shapes still on the canvas that the next save leaves out (their data could not be saved).
   * Their previously saved version must survive the removed-shapes cleanup.
   */
  private shapesToKeepByBlueprintId = new Map<string, Set<string>>();
  /**
   * Whether the last rule load of a blueprint read every group's rules. After a complete load,
   * groups without rules are the user's doing and save as they are.
   */
  private ruleLoadCompleteByBlueprintId = new Map<string, boolean>();
  /**
   * Blueprints whose last rule load swallowed a read failure (group or bundle list, retrieve).
   * What came back may be empty only because a read failed, so a save from it would unlink
   * every group and bundle that DMS still holds. Cleared by the next rule load.
   */
  private ruleReadDegradedByBlueprintId = new Set<string>();
  /** Rule groups whose own rule list was read successfully and came back empty. */
  private confirmedEmptyRuleGroupIds = new Set<string>();
  /** Ornate shape id per CanvasShape externalId, filled while flattening the latest save. */
  private ornateIdByShapeExternalId = new Map<string, string>();
  /** Nodes built for each top-level shape in the last save, keyed by the shape's full content. */
  private shapeNodeCache = new Map<string, ShapeNodeCacheEntry>();
  /** Dirty-check serialization of upsert items that are reused between saves. */
  private serializedItemCache = new WeakMap<InstancesUpsertItem, string>();
  /** `markUserEdit` calls per blueprint, and how many of them a finished save has covered. */
  private userEditMarks = new Map<string, number>();
  private userEditConsumed = new Map<string, number>();
  /**
   * Rule groups the user removed from a blueprint, until a save has deleted their link. The edge
   * list a save reads can lag behind a just-written edge, so these ids are deleted by name too.
   */
  private removedRuleGroupIdsByBlueprintId = new Map<string, Set<string>>();
  /** Blueprints known to exist in DMS (loaded or saved). The first save of any other one stamps. */
  private persistedBlueprintIds = new Set<string>();
  /** Blueprints this editor loaded from DMS as existing: their root going missing means deleted for good. */
  private loadedExistingBlueprintIds = new Set<string>();
  /**
   * Rule groups a load handed to shapes by inheritance, not from an edge (shape id → group ids).
   * They are not assignments until the user changes them, so a save neither flattens a sheet
   * wrapper for them nor writes edges: DMS would then disagree with the baseline loaded from it.
   */
  private inheritedRuleGroupsByBlueprintId = new Map<string, Record<string, string[]>>();
  /** Deferred shape deletes of earlier saves that failed after their upsert; retried by the next save. */
  private pendingShapeRemovalsByBlueprintId = new Map<string, Array<ShapeRemoval>>();
  /** Counts deletes/unlinks done by the current save's sync steps (they run outside the upsert list). */
  private structuralWritesThisSave = 0;
  private latestSaveOptionsByBlueprintId = new Map<string, BlueprintSaveOptions | undefined>();
  private groupOwnership = new OwnershipRegistry();
  private bundleOwnership = new OwnershipRegistry();
  /**
   * Blueprints whose last load could not read part of the rule graph or the assignments (a failed
   * list was swallowed). The baseline may then lack instances DMS holds, so their saves only add.
   */
  private reconcileUnsafeBlueprintIds = new Set<string>();
  /** Blueprints whose user list failed on load: their access rights are left as DMS has them. */
  private accessReadDegradedBlueprintIds = new Set<string>();
  /** Shape edges, bundle member edges and bindings the current load read, until the prime takes them. */
  private loadReadInstances = new Map<string, BaselineItem[]>();
  /** Names a blueprint had this session (load, saves, renames): a description equal to one follows the name. */
  private knownNamesByBlueprintId = new Map<string, Set<string>>();
  /** Stored shape-config file reference per CanvasShape externalId, with the hash of its content. */
  private loadedShapeConfigRefs = new Map<string, { ref: ShapeConfigFileRef; hash: string }>();
  /** CanvasShape externalIds whose config file could not be read: left out of saves. */
  private unloadableShapeExternalIds = new Set<string>();
  /** Top-level shapes left out of the canvas (see `hydrateShapeConfigs`), kept on the root's list. */
  private unloadableTopLevelShapesByBlueprint = new Map<string, Set<string>>();
  /** Config files of the last build, by file externalId. */
  private builtShapeConfigFiles = new Map<string, ShapeConfigFile>();

  constructor(client: CogniteClient, user: User) {
    this.client = client;
    this.user = user;
  }

  private warnIfRetrieveMismatch(
    requested: Array<{ space: string; externalId: string }>,
    returned: Array<{ space?: string; externalId?: string } | undefined> | undefined,
    context: string
  ): void {
    const items = returned ?? [];
    if (requested.length <= items.length) return;
    const retSet = new Set(
      items
        .filter((n): n is { space?: string; externalId: string } => Boolean(n?.externalId))
        .map((n) => `${String(n.space)}:${String(n.externalId)}`)
    );
    const missing = requested.filter((r) => !retSet.has(`${r.space}:${r.externalId}`));
    if (missing.length > 0) {
      log.warn(
        `[BlueprintDMSService] instances.retrieve returned fewer items than requested (${context}): missing ${missing.length}`,
        missing.map((m) => `${m.space}:${m.externalId}`)
      );
    }
  }

  /**
   * List all blueprints the user has access to (not the ones in Recently deleted)
   */
  async list(): Promise<BlueprintReference[]> {
    try {
      return await this.listVisibleBlueprints(NOT_ARCHIVED_FILTER, false);
    } catch (error) {
      log.error("[BlueprintDMSService] Error listing blueprints:", error);
      throw error;
    }
  }

  /** Blueprints in Recently deleted that the user can see, with when and by whom they were deleted. */
  async listRecentlyDeleted(): Promise<BlueprintReference[]> {
    try {
      return await this.listVisibleBlueprints(ARCHIVED_FILTER, true);
    } catch (error) {
      log.error("[BlueprintDMSService] Error listing recently deleted blueprints:", error);
      throw error;
    }
  }

  private async listVisibleBlueprints(
    filter: typeof NOT_ARCHIVED_FILTER | typeof ARCHIVED_FILTER,
    recentlyDeleted: boolean
  ): Promise<BlueprintReference[]> {
    // Fetch blueprints with multi-source read (CogniteDescribable + Creatable + DigitalBlueprint)
    const items = await paginateInstancesList((cursor) =>
      withDmsLeafRetry("list DigitalBlueprint nodes", () =>
        this.client.instances.list({
          instanceType: "node",
          sources: [{ source: viewSource(DIGITAL_BLUEPRINT_VIEW) }],
          filter,
          limit: 1000,
          cursor,
        })
      )
    );

    const nodes = items
      .map((node) => assertCDFNode(node))
      .filter((node) => !BLUEPRINT_SCHEMA_NODE_EXTERNAL_IDS.has(node.externalId));
    const propsOf = (node: CDFNode) =>
      extractInstanceProps<DigitalBlueprintInstance>(node, DIGITAL_BLUEPRINT_VIEW);

    // Fetch CDF_User nodes for createdBy (and, for deleted ones, updatedBy) references
    const userRefs = new Set<string>();
    nodes.forEach((node) => {
      const props = propsOf(node);
      if (props.createdBy?.externalId) {
        userRefs.add(props.createdBy.externalId);
      }
      if (recentlyDeleted && props.updatedBy?.externalId) {
        userRefs.add(props.updatedBy.externalId);
      }
    });

    const users = await this.fetchUsers(Array.from(userRefs));
    const userMap = new Map(users.map((u) => [u.externalId, u]));

    const allRefs: BlueprintReference[] = nodes.map((node) => {
      const props = propsOf(node);

      // Resolve createdBy user
      const createdByUser = props.createdBy?.externalId
        ? userMap.get(props.createdBy.externalId)
        : undefined;

      return {
        externalId: props.externalId,
        name: props.name || "Untitled Blueprint",
        lastOpened: props.lastOpened ? new Date(props.lastOpened).getTime() : 0,
        createdBy: resolveCreatedByUser(createdByUser, props.createdBy),
        ...visibilityAccessFields(props),
        accessRights: [], // Not loaded in list view for performance
        ...(recentlyDeleted ? this.deletedInfo(node, props, userMap) : {}),
      };
    });

    // Superusers see all blueprints regardless of visibility
    if (this.user.role === "superuser") return allRefs;

    // Filter to only blueprints the user has access to, excluding PROTECTED
    // blueprints owned by others (accessible via direct link, but not discoverable)
    return allRefs.filter((ref) => {
      const access = this.getAccessRights(ref);
      if (access === "NONE") return false;
      const visibility = resolveVisibility(ref);
      if (visibility === "PROTECTED" && !this.isOwner(ref)) return false;
      return true;
    });
  }

  /** Nothing writes a blueprint after Delete, so its last update is the deletion. */
  private deletedInfo(
    node: CDFNode,
    props: DigitalBlueprintInstance,
    users: ReadonlyMap<string, CDFUserInstance>
  ): Pick<BlueprintReference, "isArchived" | "deletedAt" | "deletedBy"> {
    const updatedBy = props.updatedBy;
    return {
      isArchived: true,
      ...(typeof node.lastUpdatedTime === "number" ? { deletedAt: node.lastUpdatedTime } : {}),
      ...(updatedBy?.externalId
        ? { deletedBy: resolveCreatedByUser(users.get(updatedBy.externalId), updatedBy) }
        : {}),
    };
  }

  /** The reference of a blueprint in Recently deleted, including who deleted it and when. */
  private async buildDeletedReference(
    node: CDFNode,
    props: DigitalBlueprintInstance
  ): Promise<BlueprintReference> {
    const [accessRights, users] = await Promise.all([
      this.loadAccessRights(props.accessRights || []),
      this.fetchUsers(
        [props.createdBy?.externalId, props.updatedBy?.externalId].filter((id): id is string =>
          Boolean(id)
        )
      ),
    ]);
    const userMap = new Map(users.map((u) => [u.externalId, u]));
    const createdByUser = props.createdBy ? userMap.get(props.createdBy.externalId) : undefined;
    return {
      ...this.buildReferenceForCanvasData(props, accessRights, createdByUser),
      ...this.deletedInfo(node, props, userMap),
    };
  }

  /**
   * Whether a blueprint is in Recently deleted. Reads only the blueprint node, so a link to a deleted
   * blueprint can be recognised without loading any of its canvas. A blueprint that does not exist yet
   * counts as not deleted.
   */
  async getArchivedState(
    blueprintId: string
  ): Promise<{ archived: false } | { archived: true; blueprint: BlueprintReference }> {
    const response = await withDmsLeafRetry("retrieve DigitalBlueprint node (archived state)", () =>
      this.client.instances.retrieve({
        sources: [
          {
            source: {
              type: "view",
              space: DIGITAL_BLUEPRINT_VIEW.space,
              externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
              version: DIGITAL_BLUEPRINT_VIEW.version,
            },
          },
        ],
        items: [{ externalId: blueprintId, space: BLUEPRINT_SPACE, instanceType: "node" }],
      })
    );
    const item = response.items?.[0];
    if (!item) return { archived: false };
    const node = assertCDFNode(item);
    const props = extractInstanceProps<DigitalBlueprintInstance>(node, DIGITAL_BLUEPRINT_VIEW);
    if (props.isArchived !== true) return { archived: false };
    return { archived: true, blueprint: await this.buildDeletedReference(node, props) };
  }

  /**
   * Load a single blueprint with all its related data (Phases A+B in one call; same as
   * `loadCanvasPhase` + `loadRulesPhase` in sequence).
   */
  async load(
    blueprintId: string
  ): Promise<{ definition: BlueprintDefinition; reference: BlueprintReference }> {
    log.debug(`Blueprint DMS: Starting load operation for blueprint: ${blueprintId}`);
    try {
      const canvas = await timed("load:canvas", () => this.loadCanvasPhase(blueprintId));
      if (canvas.kind === "missing") {
        markMissingBlueprint(canvas.definition);
        return { definition: canvas.definition, reference: canvas.reference };
      }
      const rules = await timed("load:rules", () =>
        this.loadRulesPhase(canvas.blueprintProps, canvas.shapes)
      );
      const definition = this.nodesToBlueprintDefinition(
        canvas.blueprintProps,
        canvas.smartTags,
        canvas.backgroundFiles,
        canvas.shapes,
        canvas.accessRights,
        canvas.createdByUser,
        rules.ruleGroups,
        rules.shapeRuleGroups,
        rules.ruleBundles
      );
      const reference = this.buildReferenceForCanvasData(
        canvas.blueprintProps,
        canvas.accessRights,
        canvas.createdByUser
      );
      log.debug(
        `Blueprint DMS: Loaded ${canvas.smartTags.length} smart tags, ${canvas.backgroundFiles.length} background files, ${canvas.shapes.length} shapes, ${canvas.accessRights.length} access rights, ${rules.ruleGroups.length} rule groups`
      );
      this.rememberLoadedShapeRows(blueprintId, canvas.shapes);
      this.rememberSavedOrnateShapes(blueprintId, definition.ornateShapes);
      this.persistedBlueprintIds.add(blueprintId);
      this.loadedExistingBlueprintIds.add(blueprintId);
      this.pendingShapeRemovalsByBlueprintId.delete(blueprintId);
      this.inheritedRuleGroupsByBlueprintId.set(
        blueprintId,
        onlyInheritedRuleGroups(definition.shapeRuleGroups, rules.shapeRuleGroups)
      );

      // Prime the dirty-save baseline from what we just loaded. Without this, the FIRST save after
      // opening a blueprint (e.g. a rename) has an empty baseline and re-upserts every node/edge
      // (~24k items → ~50s at concurrency 1). Since these items reflect current DMS state, a save
      // that changes only the name will then upsert just the blueprint node.
      // Only the edges DMS holds count: inherited groups never made a node or an edge.
      // The prime only builds nodes: it never reads or writes CDF (no uploads, no user nodes).
      this.rememberBlueprintName(blueprintId, definition.name);
      try {
        const primedNodes = await timed("load:prime-save-baseline", () =>
          this.blueprintDefinitionToNodes(
            { ...definition, shapeRuleGroups: rules.shapeRuleGroups },
            blueprintId,
            { knownToExist: true, prime: true }
          )
        );
        const dedupedPrime = new Map<string, InstancesUpsertItem>();
        for (const n of primedNodes) {
          dedupedPrime.set(`${n.space}:${n.externalId}`, n);
        }
        const baseline = this.buildUpsertSnapshotMap([...dedupedPrime.values()]);
        this.addLoadedOnlyInstances(blueprintId, definition, baseline);
        this.rememberSavedItemMap(blueprintId, baseline);
      } catch (error) {
        log.warn("[BlueprintDMSService] Failed to prime lastSavedItemMap from load", error);
      }
      this.loadReadInstances.delete(blueprintId);
      return { definition, reference };
    } catch (error) {
      if (!(error instanceof BlueprintInRecentlyDeletedError)) {
        log.error(`[BlueprintDMSService] Error loading blueprint ${blueprintId}:`, error);
      }
      throw error;
    }
  }

  /**
   * **Phase A (Progressive load):** blueprint node + shapes, backgrounds, smart tags, access, createdBy.
   * Does not load rule groups, bundles, or shape–ruleGroup assignments (Phase B: `loadRulesPhase`).
   */
  async loadCanvasPhase(blueprintId: string): Promise<LoadCanvasPhaseResult> {
    const emptyBlueprintResult: Extract<LoadCanvasPhaseResult, { kind: "missing" }> = {
      kind: "missing" as const,
      definition: {
        externalId: blueprintId,
        name: "Untitled Blueprint",
        // A blueprint that doesn't exist yet in DMS is about to be created by the current
        // user — declare them the owner immediately so createdBy is never "unknown".
        createdBy: this.user,
        lastOpened: Date.now(),
        nonPDFFiles: [],
        ornateShapes: [],
        timeSeriesTags: [],
        ruleGroups: [],
        ruleBundles: [],
        shapeRuleGroups: {},
      },
      reference: {
        externalId: blueprintId,
        name: "Untitled Blueprint",
        lastOpened: Date.now(),
        createdBy: this.user,
        accessRights: [],
      },
    };

    const blueprintResponse = await withDmsLeafRetry(
      "retrieve DigitalBlueprint node (loadCanvasPhase)",
      () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: DIGITAL_BLUEPRINT_VIEW.space,
                externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
                version: DIGITAL_BLUEPRINT_VIEW.version,
              },
            },
          ],
          items: [
            {
              externalId: blueprintId,
              space: BLUEPRINT_SPACE,
              instanceType: "node",
            },
          ],
        })
    );

    if (!blueprintResponse.items || blueprintResponse.items.length === 0) {
      // Nothing in DMS yet, so there are no rules that could have failed to load.
      this.ruleLoadCompleteByBlueprintId.set(blueprintId, true);
      return emptyBlueprintResult;
    }

    const blueprintNode = assertCDFNode(blueprintResponse.items[0]);
    const blueprintProps = extractInstanceProps<DigitalBlueprintInstance>(
      blueprintNode,
      DIGITAL_BLUEPRINT_VIEW
    );

    if (blueprintProps.isArchived === true) {
      throw new BlueprintInRecentlyDeletedError(
        await this.buildDeletedReference(blueprintNode, blueprintProps)
      );
    }

    const [smartTags, backgroundFiles, shapes, accessRights, createdByUser] = await Promise.all([
      this.loadSmartTags(blueprintProps.smartTags || []),
      this.loadBackgroundFiles(blueprintProps.backgroundFiles || []),
      this.loadCanvasShapesForBlueprint(blueprintId, blueprintProps.shapes || []),
      this.loadAccessRights(blueprintProps.accessRights || [], blueprintId),
      blueprintProps.createdBy
        ? this.fetchUser(blueprintProps.createdBy.externalId)
        : Promise.resolve(undefined),
    ]);

    return {
      kind: "ok",
      blueprintProps,
      smartTags,
      backgroundFiles,
      shapes,
      accessRights,
      createdByUser,
    };
  }

  /**
   * **Phase B (Progressive load):** rule graph + shape–rule group assignments. Run after `loadCanvasPhase`
   * so `shapes` and `ruleGroupIds` are available without re-listing canvas shapes.
   */
  async loadRulesPhase(
    blueprintProps: DigitalBlueprintInstance,
    shapes: CanvasShapeInstance[]
  ): Promise<LoadRulesPhaseResult> {
    this.ruleReadDegradedByBlueprintId.delete(blueprintProps.externalId);
    this.reconcileUnsafeBlueprintIds.delete(blueprintProps.externalId);
    this.loadReadInstances.set(blueprintProps.externalId, []);
    const [loadedGroups, loadedBundles] = await Promise.all([
      this.loadRuleGroups(blueprintProps.externalId),
      this.loadRuleBundles(blueprintProps.externalId),
    ]);
    // Order is position: sort by the stored order (ties by id) and renumber, so every reader and
    // the next save agree. Bundle members follow the group order.
    const { ruleGroups, ruleBundles } = orderLoadedRuleGraph(loadedGroups, loadedBundles);
    this.uncheckedRuleGroupIdsByBlueprint.delete(blueprintProps.externalId);
    this.rememberSavedRuleIdsForBlueprint(blueprintProps.externalId, ruleGroups);
    // Prime the global rule-group signature cache from freshly-loaded content: DMS already holds
    // exactly this content, so the next blueprint save can skip re-persisting these groups unless
    // the user actually changes them. Fixes the "open a large blueprint then rename it" slow path.
    this.rememberGlobalRuleGroupsAsSaved(ruleGroups);
    const ruleGroupIds = ruleGroups.map((rg) => rg.id);
    const shapeRuleGroups = await this.loadShapeRuleGroupAssignments(
      blueprintProps,
      shapes,
      ruleGroupIds
    );
    // A group without rules is either really empty (confirmed by its own rule list) or its rules
    // failed to load (e.g. 429). Only the latter makes a zero-rules save suspicious.
    const unconfirmedEmptyGroups = ruleGroups.filter(
      (g) => (g.rules?.length ?? 0) === 0 && !this.confirmedEmptyRuleGroupIds.has(g.id)
    );
    this.ruleLoadCompleteByBlueprintId.set(
      blueprintProps.externalId,
      unconfirmedEmptyGroups.length === 0 &&
        !this.ruleReadDegradedByBlueprintId.has(blueprintProps.externalId)
    );
    return { ruleGroups, ruleBundles, shapeRuleGroups };
  }

  /** Blueprint + reference for Phase A with empty rules/bundles/shapeRuleGroups (for merged UI state while Phase B is loading / on error). */
  buildDefinitionCanvasOnly(phase: LoadCanvasPhaseOk): BlueprintDefinition {
    return this.nodesToBlueprintDefinition(
      phase.blueprintProps,
      phase.smartTags,
      phase.backgroundFiles,
      phase.shapes,
      phase.accessRights,
      phase.createdByUser,
      [],
      {},
      []
    );
  }

  buildReferenceFromCanvasOk(phase: LoadCanvasPhaseOk): BlueprintReference {
    return this.buildReferenceForCanvasData(
      phase.blueprintProps,
      phase.accessRights,
      phase.createdByUser
    );
  }

  private buildReferenceForCanvasData(
    blueprintProps: DigitalBlueprintInstance,
    accessRights: AccessRightsWithUserData,
    createdByUser: CDFUserInstance | undefined
  ): BlueprintReference {
    return {
      externalId: blueprintProps.externalId,
      name: blueprintProps.name || "Untitled Blueprint",
      lastOpened: blueprintProps.lastOpened
        ? new Date(blueprintProps.lastOpened).getTime()
        : Date.now(),
      createdBy: resolveCreatedByUser(createdByUser, blueprintProps.createdBy),
      accessRights: accessRights.map((ar) => ({
        email: ar.userData?.email || ar.user?.externalId || UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID,
        access: ar.accessLevel as AccessRightType,
        name: ar.userData?.name,
        userExternalId: ar.userData?.externalId ?? ar.user?.externalId,
      })),
      ...visibilityAccessFields(blueprintProps),
    };
  }

  /**
   * The BlueprintUser an access right points at: the stored relation when the entry came from a
   * load, otherwise the user of its email. Never "unknown": an entry without either is skipped.
   */
  private accessRightUserExternalId(accessRight: AccessRight): string | undefined {
    if (accessRight.userExternalId) return accessRight.userExternalId;
    const email = accessRight.email?.trim();
    if (!email || email === UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID) return undefined;
    return getBlueprintUserExternalId({ email, role: "viewer" });
  }

  /** Emails of access rights whose user node may not exist yet (added since the load). */
  private accessRightEmailsToEnsure(accessRights: AccessRight[] | undefined): string[] {
    return (accessRights ?? [])
      .filter((a) => !a.userExternalId && this.accessRightUserExternalId(a))
      .map((a) => a.email.trim());
  }

  private async buildAccessRightNodes(
    blueprintExternalId: string,
    accessRights: AccessRight[] | undefined
  ): Promise<{ nodes: InstancesUpsertItem[]; refs: DirectRelation[] }> {
    await Promise.all(
      this.accessRightEmailsToEnsure(accessRights).map((email) => this.ensureUserNodeByEmail(email))
    );
    return this.buildAccessRightItems(blueprintExternalId, accessRights);
  }

  /** AccessRight nodes and refs, without reading or writing anything. */
  private buildAccessRightItems(
    blueprintExternalId: string,
    accessRights: AccessRight[] | undefined
  ): { nodes: InstancesUpsertItem[]; refs: DirectRelation[] } {
    const nodes: InstancesUpsertItem[] = [];
    const refs: DirectRelation[] = [];
    const seen = new Set<string>();
    for (const accessRight of accessRights || []) {
      const userExternalId = this.accessRightUserExternalId(accessRight);
      if (!userExternalId) {
        log.warn("[BlueprintDMSService] Skipping an access right without a known user");
        continue;
      }
      const userRef: DirectRelation = { space: BLUEPRINT_SPACE, externalId: userExternalId };
      const accessRightExternalId = `${blueprintExternalId}_access_${userRef.externalId}`;
      if (seen.has(accessRightExternalId)) continue;
      seen.add(accessRightExternalId);
      refs.push({ space: BLUEPRINT_SPACE, externalId: accessRightExternalId });
      nodes.push({
        instanceType: "node" as const,
        externalId: accessRightExternalId,
        space: BLUEPRINT_SPACE,
        sources: [
          {
            source: {
              type: "view" as const,
              space: ACCESS_RIGHT_VIEW.space,
              externalId: ACCESS_RIGHT_VIEW.externalId,
              version: ACCESS_RIGHT_VIEW.version,
            },
            properties: {
              user: userRef,
              accessLevel: accessRight.access,
            },
          },
        ],
      });
    }
    return { nodes, refs };
  }

  /**
   * Change who can see a blueprint without saving the rest of it: the AccessRight nodes and the
   * DigitalBlueprint's `visibility` / `accessRights`. Removed people simply drop off the list,
   * exactly as a full save does.
   */
  async updateAccess(
    blueprintExternalId: string,
    accessRights: AccessRight[] | undefined,
    visibility: AccessType | undefined
  ): Promise<void> {
    await this.assertBlueprintNotArchived(blueprintExternalId);
    const endSpan = perfSpan("share:update-access");
    const [access, updatedByRef] = await Promise.all([
      this.buildAccessRightNodes(blueprintExternalId, accessRights),
      this.ensureUserNode(this.user),
    ]);
    const blueprintNode: InstancesUpsertItem = {
      instanceType: "node",
      externalId: blueprintExternalId,
      space: BLUEPRINT_SPACE,
      sources: [
        {
          source: {
            type: "view",
            space: DIGITAL_BLUEPRINT_VIEW.space,
            externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
            version: DIGITAL_BLUEPRINT_VIEW.version,
          },
          properties: toNodeUpsertProperties({
            ...(visibility ? { visibility } : {}),
            accessRights: access.refs,
            ...(updatedByRef && { updatedBy: updatedByRef }),
          }),
        },
      ],
    };
    await withDmsLeafRetry("upsert access rights", () =>
      this.client.instances.upsert({
        items: [...access.nodes, blueprintNode],
        autoCreateDirectRelations: true,
        replace: false,
      })
    );
    // The next full save compares against what DMS now holds; forget the old blueprint node.
    const savedMap = this.lastSavedItemMap.get(blueprintExternalId);
    if (savedMap) {
      for (const item of [...access.nodes, blueprintNode]) {
        savedMap.delete(this.upsertItemKey(item));
      }
    }
    endSpan();
  }

  /**
   * Change a blueprint's name without saving the rest of it. A description that was empty or
   * equal to the old name follows the new name.
   */
  async renameBlueprint(blueprintExternalId: string, name: string): Promise<void> {
    const root = await this.readBlueprintRootState(blueprintExternalId);
    if (root.archived) throw new BlueprintArchivedSaveError();
    const descriptionFollows = !root.description || root.description === root.name;
    const updatedByRef = await this.ensureUserNode(this.user);
    const blueprintNode: InstancesUpsertItem = {
      instanceType: "node",
      externalId: blueprintExternalId,
      space: BLUEPRINT_SPACE,
      sources: [
        {
          source: {
            type: "view",
            space: DIGITAL_BLUEPRINT_VIEW.space,
            externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
            version: DIGITAL_BLUEPRINT_VIEW.version,
          },
          properties: toNodeUpsertProperties({
            name,
            ...(descriptionFollows ? { description: name } : {}),
            // A rename is an edit: it moves the blueprint in the "Last edited" order, like a save.
            lastOpened: new Date().toISOString(),
            ...(updatedByRef && { updatedBy: updatedByRef }),
          }),
        },
      ],
    };
    await withDmsLeafRetry("rename blueprint", () =>
      this.client.instances.upsert({
        items: [blueprintNode],
        autoCreateDirectRelations: true,
        replace: false,
      })
    );
    // The next full save compares against what DMS now holds; forget the old blueprint node.
    this.lastSavedItemMap.get(blueprintExternalId)?.delete(this.upsertItemKey(blueprintNode));
    if (root.name) this.rememberBlueprintName(blueprintExternalId, root.name);
    this.rememberBlueprintName(blueprintExternalId, name);
  }

  /**
   * Move a blueprint to Recently deleted (`true`) or restore it (`false`). Only Delete and Restore
   * write `isArchived`; saves never do, so an open copy can't bring a deleted blueprint back.
   */
  async setArchived(blueprintExternalId: string, isArchived: boolean): Promise<void> {
    const blueprint = await this.loadBlueprintReferenceForAccessCheck(blueprintExternalId);
    if (this.user.role === "viewer" || this.getAccessRights(blueprint) !== "WRITE") {
      throw new Error("You do not have permission to delete or restore this blueprint");
    }
    const updatedByRef = await this.ensureUserNode(this.user);
    const blueprintNode: InstancesUpsertItem = {
      instanceType: "node",
      externalId: blueprintExternalId,
      space: BLUEPRINT_SPACE,
      sources: [
        {
          source: viewSource(DIGITAL_BLUEPRINT_VIEW),
          properties: toNodeUpsertProperties({ isArchived, updatedBy: updatedByRef }),
        },
      ],
    };
    await withDmsLeafRetry(isArchived ? "delete blueprint (archive)" : "restore blueprint", () =>
      this.client.instances.upsert({
        items: [blueprintNode],
        autoCreateDirectRelations: true,
        replace: false,
      })
    );
    this.lastSavedItemMap.get(blueprintExternalId)?.delete(this.upsertItemKey(blueprintNode));
  }

  /** Rule ids the last save of this blueprint was asked to delete but could not (see the field). */
  getUnconfirmedRuleDeletes(blueprintExternalId: string): string[] {
    return [...(this.unconfirmedDeletesByBlueprintId.get(blueprintExternalId)?.ruleIds ?? [])];
  }

  /** See `ruleLoadCompleteByBlueprintId`. Unknown (never loaded here) counts as not complete. */
  isRuleLoadComplete(blueprintExternalId: string): boolean {
    return this.ruleLoadCompleteByBlueprintId.get(blueprintExternalId) === true;
  }

  /** Groups the last load of a blueprint gave shapes by inheritance (see the field). */
  inheritedRuleGroupsOf(blueprintExternalId: string): Record<string, string[]> | undefined {
    const inherited = this.inheritedRuleGroupsByBlueprintId.get(blueprintExternalId);
    return inherited ? { ...inherited } : undefined;
  }

  /** A new copy of a loaded blueprint is as complete as its source. */
  inheritRuleLoadCompleteness(targetExternalId: string, sourceExternalId: string): void {
    this.ruleLoadCompleteByBlueprintId.set(
      targetExternalId,
      this.isRuleLoadComplete(sourceExternalId)
    );
  }

  /**
   * Records that the user changed this blueprint. The next save that writes anything stamps
   * "Last edited". Unlike a save option it survives save coalescing.
   */
  markUserEdit(blueprintExternalId: string): void {
    this.userEditMarks.set(
      blueprintExternalId,
      (this.userEditMarks.get(blueprintExternalId) ?? 0) + 1
    );
  }

  /**
   * The user removed these rule groups from the blueprint: the next save also deletes this
   * blueprint's link edge and config node for each, whatever the edge list returns. Never touches
   * the group itself (a library group is shared).
   */
  markRuleGroupsRemoved(blueprintExternalId: string, ruleGroupIds: string[]): void {
    if (ruleGroupIds.length === 0) return;
    const known = this.removedRuleGroupIdsByBlueprintId.get(blueprintExternalId) ?? new Set();
    for (const id of ruleGroupIds) known.add(id);
    this.removedRuleGroupIdsByBlueprintId.set(blueprintExternalId, known);
  }

  /**
   * These rule groups are on the blueprint again (imported, or put back after a failed delete): the
   * next save must not delete their link edge and config node by id. Undoes `markRuleGroupsRemoved`.
   */
  markRuleGroupsRestored(blueprintExternalId: string, ruleGroupIds: string[]): void {
    const known = this.removedRuleGroupIdsByBlueprintId.get(blueprintExternalId);
    if (!known) return;
    for (const id of ruleGroupIds) known.delete(id);
    if (known.size === 0) this.removedRuleGroupIdsByBlueprintId.delete(blueprintExternalId);
  }

  /**
   * Runs `write` after every save queued so far for this blueprint, and makes later saves wait for
   * it (it joins the same queue as `save`). A delete save already running has then finished before
   * a re-import writes the group's edge and config, so it cannot delete them afterwards; a save
   * that starts later reads the removed set after the import cleared it.
   */
  private runAfterQueuedSaves<T>(blueprintExternalId: string, write: () => Promise<T>): Promise<T> {
    const last = this.saveTailByBlueprintId.get(blueprintExternalId) ?? Promise.resolve();
    const done = (async () => {
      try {
        await last;
      } catch {
        // an earlier save failed; the write is independent of it
      }
      return write();
    })();
    this.saveTailByBlueprintId.set(blueprintExternalId, done);
    return done;
  }

  /** See `shapesToKeepByBlueprintId`. Replaces the previous list for this blueprint. */
  setShapesToKeepOnSave(blueprintExternalId: string, ornateShapeIds: string[]): void {
    if (ornateShapeIds.length === 0) {
      this.shapesToKeepByBlueprintId.delete(blueprintExternalId);
    } else {
      this.shapesToKeepByBlueprintId.set(blueprintExternalId, new Set(ornateShapeIds));
    }
  }

  /**
   * Save a blueprint (create or update)
   */
  async save(
    blueprint: BlueprintDefinition,
    options?: BlueprintSaveOptions
  ): Promise<BlueprintReference> {
    const externalId = blueprint.externalId || uuid();
    const bp: BlueprintDefinition = { ...blueprint, externalId };
    this.latestSaveIntentByBlueprintId.set(externalId, bp);
    this.latestSaveOptionsByBlueprintId.set(externalId, options);
    const last = this.saveTailByBlueprintId.get(externalId) ?? Promise.resolve();
    const done = (async () => {
      try {
        await last;
      } catch {
        // previous save failed; still run this attempt with the latest client state
      }
      const latest = this.latestSaveIntentByBlueprintId.get(externalId) ?? bp;
      const latestOptions = this.latestSaveOptionsByBlueprintId.get(externalId);
      return timed("save:total", () => this.saveUnsynchronized(latest, latestOptions));
    })();
    this.saveTailByBlueprintId.set(externalId, done);
    return done;
  }

  private upsertItemKey(item: InstancesUpsertItem): string {
    return `${item.space}:${item.externalId}`;
  }

  /** Copy of a blueprint root node upsert item with properties added (e.g. `lastOpened`). */
  private withRootProperties(
    item: InstancesUpsertItem | undefined,
    properties: Record<string, unknown>
  ): InstancesUpsertItem | undefined {
    if (!item || item.instanceType !== "node" || !item.sources?.length) return undefined;
    const [first, ...rest] = item.sources;
    return {
      ...item,
      sources: [
        {
          ...first,
          properties: toNodeUpsertProperties({
            ...(first.properties as Record<string, unknown>),
            ...properties,
          }),
        },
        ...rest,
      ],
    };
  }

  /**
   * Property keys excluded from dirty-tracking. `zIndex` is assigned from the shape's array
   * position at serialization time (see `blueprintDefinitionToNodes`) and is never read back on
   * load, so it changes on every export cycle and would otherwise mark every shape dirty — making
   * a name-only save re-upsert all shapes. Excluding it here (dirty-check only; the value is still
   * written in the actual upsert payload) lets renames/small edits upsert just what changed.
   *
   * `lastOpened` ("Last edited") is likewise excluded: it is stamped only when a save writes a
   * user change, so it can never be the reason a save writes.
   */
  private static readonly VOLATILE_DIRTY_CHECK_KEYS = ["zIndex", "lastOpened"];

  /**
   * Canonicalize a value for dirty-tracking: deep-sort object keys (so a load→export round-trip
   * that reorders keys — e.g. `shapeConfig` where `id` moves position — is not seen as a change),
   * preserve array order (element order can be meaningful), and drop volatile keys (`zIndex`, an
   * array-position index that changes every export and is never read back on load).
   */
  private canonicalizeForDirtyCheck(value: unknown): unknown {
    if (Array.isArray(value)) {
      return value.map((v) => this.canonicalizeForDirtyCheck(v));
    }
    if (value !== null && typeof value === "object") {
      const source = value as Record<string, unknown>;
      const sorted: Record<string, unknown> = {};
      for (const key of Object.keys(source).sort()) {
        if (BlueprintDMSService.VOLATILE_DIRTY_CHECK_KEYS.includes(key)) continue;
        sorted[key] = this.canonicalizeForDirtyCheck(source[key]);
      }
      return sorted;
    }
    return value;
  }

  private serializeUpsertItem(item: InstancesUpsertItem): string {
    const cached = this.serializedItemCache.get(item);
    if (cached !== undefined) return cached;
    const serialized = JSON.stringify(this.canonicalizeForDirtyCheck(item));
    this.serializedItemCache.set(item, serialized);
    return serialized;
  }

  private buildUpsertSnapshotMap(items: InstancesUpsertItem[]): Map<string, string> {
    const snapshot = new Map<string, string>();
    for (const item of items) {
      snapshot.set(this.upsertItemKey(item), this.serializeUpsertItem(item));
    }
    return snapshot;
  }

  /**
   * Return upsert items that differ from the last successful save. When any item is dirty,
   * also include the root DigitalBlueprint node and all edges so relation lists stay consistent.
   */
  private filterDirtyUpsertItems(
    allItems: InstancesUpsertItem[],
    blueprintExternalId: string,
    options?: BlueprintSaveOptions
  ): { itemsToUpsert: InstancesUpsertItem[]; changedCount: number } {
    if (options?.forceFullSave === true) {
      return { itemsToUpsert: allItems, changedCount: allItems.length };
    }

    const savedMap = this.getSavedItemMap(blueprintExternalId);
    const dirtyKeys = new Set<string>();
    for (const item of allItems) {
      const key = this.upsertItemKey(item);
      const current = this.serializeUpsertItem(item);
      const stored = savedMap?.get(key);
      if (current !== stored) {
        dirtyKeys.add(key);
      }
    }

    if (dirtyKeys.size === 0) {
      return { itemsToUpsert: [], changedCount: 0 };
    }

    const includeKeys = new Set(dirtyKeys);
    for (const item of allItems) {
      const key = this.upsertItemKey(item);
      const isRootBlueprint =
        item.instanceType === "node" && item.externalId === blueprintExternalId;
      // Always re-upsert the root DigitalBlueprint node so its direct-relation lists
      // (shapes[], ruleGroups[]) stay consistent. Edges are content-addressable and unchanged
      // since the last save already exist in DMS — re-upserting all of them on every dirty save
      // (e.g. a name-only change) was re-sending ~all shape/rule edges for no reason, and is the
      // second-largest save cost. Dirty edges are already included via `dirtyKeys`.
      if (isRootBlueprint) {
        includeKeys.add(key);
      }
    }

    return {
      itemsToUpsert: allItems.filter((item) => includeKeys.has(this.upsertItemKey(item))),
      changedCount: dirtyKeys.size,
    };
  }

  /** Global groups just read from DMS: the next save need not write their content again. */
  private rememberGlobalRuleGroupsAsSaved(groups: RuleGroup[]): void {
    for (const rg of groups) {
      if (rg.isGlobal === true) {
        this.lastSavedGlobalRuleGroupMap.set(rg.id, ruleGroupLibrarySignature(rg));
      }
    }
  }

  /** `blueprint` without the shape rule groups its last load inherited and the user left alone. */
  private withoutInheritedAssignments(blueprint: BlueprintDefinition): BlueprintDefinition {
    const inherited = blueprint.externalId
      ? this.inheritedRuleGroupsByBlueprintId.get(blueprint.externalId)
      : undefined;
    const shapeRuleGroups = withoutInheritedRuleGroups(blueprint.shapeRuleGroups, inherited);
    return shapeRuleGroups === blueprint.shapeRuleGroups
      ? blueprint
      : { ...blueprint, shapeRuleGroups };
  }

  /** Entries a save wrote were assignments: from now on they are never taken for inherited ones. */
  private forgetPersistedInheritedRuleGroups(
    blueprintExternalId: string,
    written: Record<string, string[]> | undefined
  ): void {
    const inherited = this.inheritedRuleGroupsByBlueprintId.get(blueprintExternalId);
    if (!inherited || !written) return;
    for (const shapeId of Object.keys(written)) delete inherited[shapeId];
  }

  /**
   * Runs the deletes a save deferred until its upsert succeeded, plus those an earlier save could
   * not finish. A failure is only a warning here: DMS then holds a node and an inline copy of
   * the same shape, which loads as one shape, and the next save tries the delete again.
   */
  private async runShapeRemovals(
    blueprintExternalId: string,
    removals: Array<ShapeRemoval | undefined>,
    keep: ReadonlySet<string>
  ): Promise<void> {
    const queue = [
      ...(this.pendingShapeRemovalsByBlueprintId.get(blueprintExternalId) ?? []),
      ...removals.filter((removal): removal is ShapeRemoval => removal !== undefined),
    ];
    if (queue.length === 0) return;
    const failed: ShapeRemoval[] = [];
    for (const run of queue) {
      try {
        await run(keep);
      } catch (error) {
        failed.push(run);
        log.warn(
          "[BlueprintDMSService] Could not delete obsolete shapes after the save; will retry on the next save",
          error
        );
      }
    }
    if (failed.length > 0) this.pendingShapeRemovalsByBlueprintId.set(blueprintExternalId, failed);
    else this.pendingShapeRemovalsByBlueprintId.delete(blueprintExternalId);
  }

  /** Who a save is written as: the definition's resolvable `updatedBy`, else the current user. */
  private saver(blueprint: BlueprintDefinition): User {
    return blueprint.updatedBy && isResolvableBlueprintUser(blueprint.updatedBy)
      ? blueprint.updatedBy
      : this.user;
  }

  /**
   * The user nodes a save points at, made sure of before anything is deleted or written: the
   * saver, the owner of a new blueprint and people given access since the load. Access rights
   * that came from a load point at their stored user and need nothing.
   */
  private async ensureSaveUsers(
    externalId: string,
    blueprint: BlueprintDefinition,
    knownToExist: boolean
  ): Promise<void> {
    const users = [this.saver(blueprint)];
    if (!knownToExist) users.push(this.blueprintOwner(blueprint));
    const emails = this.accessReadDegradedBlueprintIds.has(externalId)
      ? []
      : this.accessRightEmailsToEnsure(blueprint.accessRights);
    await Promise.all([
      ...users.map((user) => this.ensureUserNode(user)),
      ...emails.map((email) => this.ensureUserNodeByEmail(email)),
    ]);
  }

  /**
   * Rule Library changes a superuser made from a blueprint: library groups whose content changed
   * (and groups made library ones), and bundles made library ones. Nobody else's save writes
   * library data; the blueprint save itself never does (see `isLibraryOwned`).
   */
  private async applyLibraryChanges(
    blueprint: BlueprintDefinition
  ): Promise<{ groups: number; rules: number }> {
    const counts = { groups: 0, rules: 0 };
    if (this.user.role !== "superuser") return counts;

    // Unchanged library groups are skipped: re-writing every one of them made saves slow.
    const toPersist: Array<{ rg: RuleGroup; signature: string }> = [];
    for (const rg of blueprint.ruleGroups || []) {
      if (rg.isGlobal !== true || (rg.rules?.length ?? 0) === 0) continue;
      const signature = ruleGroupLibrarySignature(rg);
      if (this.lastSavedGlobalRuleGroupMap.get(rg.id) === signature) continue;
      toPersist.push({ rg, signature });
    }
    const persistOne = async ({ rg, signature }: { rg: RuleGroup; signature: string }) => {
      await BlueprintDMSService.saveGlobalRuleGroup(this.client, rg);
      this.lastSavedGlobalRuleGroupMap.set(rg.id, signature);
      this.groupOwnership.remember(rg.id, true);
      counts.groups += 1;
      counts.rules += rg.rules?.length ?? 0;
      this.structuralWritesThisSave += 1;
    };
    // Each group has its own ids, so two can be written at once. A 409 is retried once, alone.
    const conflicted: Array<{ rg: RuleGroup; signature: string }> = [];
    await runWithPool(toPersist, 2, async (entry) => {
      try {
        await persistOne(entry);
      } catch (error) {
        if (!isConcurrencyConflict(error)) throw error;
        conflicted.push(entry);
      }
    });
    for (const entry of conflicted) await persistOne(entry);

    for (const bundle of blueprint.ruleBundles || []) {
      if (bundle.isGlobal !== true || this.bundleOwnership.known(bundle.id) !== "local") continue;
      await BlueprintDMSService.saveGlobalRuleBundle(this.client, bundle);
      this.bundleOwnership.remember(bundle.id, true);
      this.structuralWritesThisSave += 1;
    }
    return counts;
  }

  /** What a deferred removal must not delete: the save's items, and `file:<id>` for files in use. */
  private removalKeepSet(items: InstancesUpsertItem[]): Set<string> {
    const keep = new Set<string>();
    for (const item of items) {
      keep.add(this.upsertItemKey(item));
      if (item.instanceType !== "node") continue;
      const ref = shapeConfigFileRefOf(
        (item.sources?.[0]?.properties as Record<string, unknown> | undefined)?.shapeConfig
      );
      if (ref) keep.add(`file:${ref.configFileExternalId}`);
    }
    return keep;
  }

  /** The reference a saved shape now holds to `file`, as the load would have recorded it. */
  private shapeConfigRefInItems(
    items: InstancesUpsertItem[],
    file: ShapeConfigFile
  ): { ref: ShapeConfigFileRef; hash: string } | undefined {
    const item = items.find(
      (i) => i.instanceType === "node" && i.externalId === file.shapeExternalId
    );
    const ref = shapeConfigFileRefOf(
      (item?.sources?.[0]?.properties as Record<string, unknown> | undefined)?.shapeConfig
    );
    return ref?.configFileHash ? { ref: { ...ref }, hash: ref.configFileHash } : undefined;
  }

  /** After a save: the groups and bundles it wrote as the blueprint's own are known as such. */
  private rememberLocalOwnership(blueprint: BlueprintDefinition): void {
    const superuser = this.user.role === "superuser";
    for (const g of blueprint.ruleGroups || []) {
      if (!isLibraryOwned(g.isGlobal, this.groupOwnership.known(g.id), superuser)) {
        this.groupOwnership.remember(g.id, false);
      }
    }
    for (const b of blueprint.ruleBundles || []) {
      if (!isLibraryOwned(b.isGlobal, this.bundleOwnership.known(b.id), superuser)) {
        this.bundleOwnership.remember(b.id, false);
      }
    }
  }

  /** Library groups a superuser made the blueprint's own in this definition. */
  private demotedLibraryGroups(blueprint: BlueprintDefinition): RuleGroup[] {
    if (this.user.role !== "superuser") return [];
    return (blueprint.ruleGroups || []).filter(
      (rg) => rg.isGlobal !== true && this.groupOwnership.known(rg.id) === "library"
    );
  }

  /**
   * What the save must delete or clear that an upsert cannot: instances in the confirmed baseline
   * the save no longer produces (only the blueprint's own, see `blueprintOwnedDeletePredicate`) and
   * properties it no longer writes. Nothing to delete without a baseline, for a new copy, or when
   * the load could not read everything the baseline would need.
   */
  private async planSaveReconcileFor(
    externalId: string,
    blueprint: BlueprintDefinition,
    current: InstancesUpsertItem[],
    options: BlueprintSaveOptions | undefined
  ): Promise<{ deletes: ReconcileDelete[]; clears: ReconcileClears }> {
    const baseline = this.getSavedItemMap(externalId);
    if (!baseline || baseline.size === 0 || options?.newBlueprint === true) {
      return { deletes: [], clears: new Map() };
    }
    const deletesAllowed =
      (this.isRuleLoadComplete(externalId) || !this.loadedExistingBlueprintIds.has(externalId)) &&
      !this.ruleReadDegradedByBlueprintId.has(externalId) &&
      !this.reconcileUnsafeBlueprintIds.has(externalId);

    const superuser = this.user.role === "superuser";
    const protectedGroupIds: ReadonlySet<string> =
      this.uncheckedRuleGroupIdsByBlueprint.get(externalId) ?? new Set<string>();
    const localGroupIds = new Set(
      (blueprint.ruleGroups || [])
        .filter((g) => !isLibraryOwned(g.isGlobal, this.groupOwnership.known(g.id), superuser))
        .map((g) => g.id)
        .filter((id) => !protectedGroupIds.has(id))
    );
    const localRuleIds = new Set<string>();
    for (const group of blueprint.ruleGroups || []) {
      if (!localGroupIds.has(group.id)) continue;
      for (const rule of group.rules || []) localRuleIds.add(rule.id);
    }
    const shapeView = viewSourceKey(CANVAS_SHAPE_VIEW);
    const ruleView = viewSourceKey(BLUEPRINT_RULE_VIEW);
    const savedShapeExternalIds = new Set<string>();
    for (const item of current) {
      if (item.instanceType !== "node") continue;
      const source = item.sources?.[0]?.source as ViewReference | undefined;
      if (source && viewSourceKey(source) === shapeView) savedShapeExternalIds.add(item.externalId);
    }
    if (deletesAllowed) {
      // Rules removed from a group the blueprint still has: their bindings and output go too.
      for (const serialized of baseline.values()) {
        if (!serialized.includes(BLUEPRINT_RULE_VIEW.externalId)) continue;
        const item = parseBaselineItem(serialized);
        const props = item?.sources?.find(
          (s) => s.source && viewSourceKey(s.source) === ruleView
        )?.properties;
        const group = (props?.ruleGroup as { externalId?: string } | undefined)?.externalId;
        if (item?.externalId && group && localGroupIds.has(group))
          localRuleIds.add(item.externalId);
      }
    }
    const localOutputIds = new Set(
      await Promise.all([...localRuleIds].map((id) => ruleOutputExternalId(id)))
    );
    const protectedShapeExternalIds = await this.protectedShapeExternalIds(externalId, blueprint);
    const localBundleIds = new Set(
      (blueprint.ruleBundles || [])
        .filter((b) => !isLibraryOwned(b.isGlobal, this.bundleOwnership.known(b.id), superuser))
        .map((b) => b.id)
    );
    const canDelete = deletesAllowed
      ? blueprintOwnedDeletePredicate({
          blueprintId: externalId,
          localRuleIds,
          localOutputIds,
          localBundleIds,
          savedShapeExternalIds,
          protectedShapeExternalIds,
          protectedGroupIds,
          shapeHasRuleGroupEdge: SHAPE_HAS_RULE_GROUP_EDGE,
          bundleHasRuleGroupEdge: BUNDLE_HAS_RULE_GROUP_EDGE,
          ruleGroupConfigView: BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
          ruleBundleConfigView: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
          ruleBindingView: BLUEPRINT_RULE_BINDING_VIEW,
          ruleOutputView: BLUEPRINT_RULE_OUTPUT_VIEW,
        })
      : () => false;
    return planSaveReconcile({
      baseline,
      current,
      itemKey: (item) => this.upsertItemKey(item),
      canDelete,
      isUnchanged: (item, serialized) => this.serializeUpsertItem(item) === serialized,
    });
  }

  /** Shapes whose stored edges and files a save leaves alone: kept, unreadable, annotation boxes. */
  private async protectedShapeExternalIds(
    externalId: string,
    blueprint: BlueprintDefinition
  ): Promise<Set<string>> {
    const ids = new Set(this.unloadableShapeExternalIds);
    const kept = [
      ...(this.shapesToKeepByBlueprintId.get(externalId) ?? []),
      ...collectDiagramAnnotationRectIdsForSkip(blueprint.ornateShapes ?? []),
    ];
    for (const ornateId of kept) {
      ids.add(await buildCanvasShapeDmsExternalId(externalId, ornateId));
    }
    return ids;
  }

  /**
   * Shape config files the save must upload (written shapes that point at a file built this
   * save) and files the baseline's shapes used that nothing saved points at any more.
   */
  private shapeConfigFileChanges(
    externalId: string,
    written: InstancesUpsertItem[],
    current: InstancesUpsertItem[],
    protectedShapes: ReadonlySet<string>
  ): { uploads: ShapeConfigFile[]; unused: string[] } {
    const fileOf = (item: { sources?: BaselineItem["sources"] }): string | undefined =>
      shapeConfigFileRefOf(item.sources?.[0]?.properties?.shapeConfig)?.configFileExternalId;
    const uploads = new Map<string, ShapeConfigFile>();
    for (const item of written) {
      if (item.instanceType !== "node") continue;
      const fileId = fileOf(item as { sources?: BaselineItem["sources"] });
      const file = fileId ? this.builtShapeConfigFiles.get(fileId) : undefined;
      if (file) uploads.set(file.externalId, file);
    }
    const used = new Set<string>();
    for (const item of current) {
      if (item.instanceType !== "node") continue;
      const fileId = fileOf(item as { sources?: BaselineItem["sources"] });
      if (fileId) used.add(fileId);
    }
    const unused = new Set<string>();
    const currentKeys = new Set(current.map((item) => this.upsertItemKey(item)));
    for (const [key, serialized] of this.getSavedItemMap(externalId) ?? []) {
      if (!serialized.includes("configFileExternalId")) continue;
      const item = parseBaselineItem(serialized);
      const fileId = item ? fileOf(item) : undefined;
      if (!fileId || used.has(fileId)) continue;
      // A shape the save leaves alone (kept or unreadable) still points at its file.
      if (!currentKeys.has(key) && item?.externalId && protectedShapes.has(item.externalId))
        continue;
      unused.add(fileId);
    }
    return { uploads: [...uploads.values()], unused: [...unused] };
  }

  private async saveUnsynchronized(
    requested: BlueprintDefinition,
    options?: BlueprintSaveOptions
  ): Promise<BlueprintReference> {
    log.debug(
      "Blueprint DMS: Starting save operation for blueprint:",
      requested.name || "Untitled"
    );
    // Groups a load inherited and the user did not touch are not assignments (see the field).
    const blueprint = this.withoutInheritedAssignments(requested);
    try {
      const externalId = blueprint.externalId || uuid();
      log.debug("Blueprint DMS: Using externalId:", externalId);

      if (
        !this.isRuleLoadComplete(externalId) &&
        this.ruleReadDegradedByBlueprintId.has(externalId)
      ) {
        const msg =
          "Skipping save: the rule groups or bundles could not be read when this blueprint opened, so saving now could unlink them";
        log.warn(`[BlueprintDMSService] ${msg}`, { externalId });
        throw new BlueprintSaveSkippedError(msg);
      }

      if (!this.isRuleLoadComplete(externalId) && isIncompleteRuleGraphSave(requested)) {
        const msg =
          "Skipping save: rule groups have zero rules while shapes still reference them (incomplete DMS load / 429)";
        log.warn(`[BlueprintDMSService] ${msg}`, {
          externalId,
          ruleGroups: blueprint.ruleGroups?.length ?? 0,
          shapeRuleGroupsKeys: Object.keys(blueprint.shapeRuleGroups || {}).length,
        });
        throw new BlueprintSaveSkippedError(msg);
      }

      // Check before reconciliation: an editor left open across Delete must not change its audit
      // timestamp, its updatedBy, or the children that will be restored.
      const blueprintNodeAlreadyExists = await this.blueprintNodeExists(externalId);
      // A blueprint this editor loaded as existing that is gone now was deleted for good: writing
      // it again would bring back a stub. Only a new blueprint's first save may create the root.
      if (
        !blueprintNodeAlreadyExists &&
        options?.newBlueprint !== true &&
        this.loadedExistingBlueprintIds.has(externalId)
      ) {
        throw new BlueprintArchivedSaveError(true);
      }
      this.structuralWritesThisSave = 0;
      // Marks made while this save runs belong to the next save.
      const userEditMarksAtStart = this.userEditMarks.get(externalId) ?? 0;
      const isUserEditSave =
        options?.userEdit === true ||
        userEditMarksAtStart > (this.userEditConsumed.get(externalId) ?? 0);

      await this.assertShapeExportComplete(externalId, blueprint, {
        isUserEditSave,
        newBlueprint: options?.newBlueprint === true,
      });

      // The users the save points at come first: a save that cannot resolve them stops before its
      // sync steps have deleted anything.
      await this.ensureSaveUsers(externalId, blueprint, blueprintNodeAlreadyExists);
      // Library groups and bundles are written only as a superuser's Rule Library changes.
      const demotedGroups = this.demotedLibraryGroups(blueprint);
      await timed("save:library-changes", () => this.applyLibraryChanges(blueprint));
      let removeObsoleteShapes: ShapeRemoval | undefined;
      if (options?.newBlueprint !== true) {
        await timed("save:sync-rule-graph", () =>
          this.syncRuleGraphBeforeSave(externalId, blueprint)
        );
        removeObsoleteShapes = await timed("save:sync-canvas-shapes", () =>
          this.syncCanvasShapesBeforeSave(externalId, blueprint)
        );
      }

      // Convert BlueprintDefinition to DMS nodes
      let nodes = await timed("save:generate-nodes", () =>
        this.blueprintDefinitionToNodes(blueprint, externalId, {
          knownToExist: blueprintNodeAlreadyExists,
        })
      );
      const rawNodeCount = nodes.length;
      log.debug(`Blueprint DMS: Generated ${rawNodeCount} nodes for blueprint ${externalId}`);

      // Deduplicate nodes by externalId+space (last-write-wins) to avoid 400 errors.
      // Dedup runs BEFORE the guard so the guard reflects what actually hits DMS.
      const deduped = new Map<string, InstancesUpsertItem>();
      for (const node of nodes) {
        const key = `${node.space}:${node.externalId}`;
        deduped.set(key, node);
      }
      nodes = [...deduped.values()];
      const dedupedCount = nodes.length;

      const allGeneratedItems = nodes;
      const { itemsToUpsert, changedCount } = this.filterDirtyUpsertItems(
        allGeneratedItems,
        externalId,
        options
      );
      log.debug(
        `Blueprint DMS: Dirty filter for ${externalId}: ${changedCount}/${dedupedCount} changed, upserting ${itemsToUpsert.length} item(s)${options?.forceFullSave ? " (forceFullSave)" : ""}`
      );

      // Upserts only add: removed links and bindings are deleted, cleared properties written as null.
      const reconcile = await timed("save:plan-reconcile", () =>
        this.planSaveReconcileFor(externalId, blueprint, allGeneratedItems, options)
      );
      const configFiles = this.shapeConfigFileChanges(
        externalId,
        itemsToUpsert,
        allGeneratedItems,
        await this.protectedShapeExternalIds(externalId, blueprint)
      );
      this.structuralWritesThisSave += reconcile.deletes.length;
      const reconcileRemoval: ShapeRemoval | undefined =
        reconcile.deletes.length > 0 || configFiles.unused.length > 0
          ? async (keep) => {
              const items = reconcile.deletes.filter(
                (item) => !keep.has(`${item.space}:${item.externalId}`)
              );
              if (items.length > 0) {
                await deleteInstancesResilient(
                  (chunk) => this.client.instances.delete(chunk),
                  items,
                  { label: "delete removed rule links" }
                );
              }
              const files = configFiles.unused.filter((id) => !keep.has(`file:${id}`));
              if (files.length > 0) await this.deleteShapeConfigFiles(files);
            }
          : undefined;
      const removalKeep = this.removalKeepSet(allGeneratedItems);

      // "Last edited" moves only when this save writes something the user changed (or when the
      // blueprint is saved for the first time). Opening, hydration and cleanup saves keep the
      // stored time.
      const isNewBlueprint = !this.persistedBlueprintIds.has(externalId);
      const stampLastEdited =
        isNewBlueprint ||
        (isUserEditSave && (changedCount > 0 || this.structuralWritesThisSave > 0));
      const settleUserEditMarks = () => {
        this.userEditConsumed.set(externalId, userEditMarksAtStart);
      };
      const storedLastOpened = blueprint.lastOpened;

      if (itemsToUpsert.length === 0 && !stampLastEdited) {
        await this.runShapeRemovals(
          externalId,
          [removeObsoleteShapes, reconcileRemoval],
          removalKeep
        );
        if (removeObsoleteShapes) this.rememberOrnateShapeIds(externalId, blueprint);
        // What the reconcile deleted (or queued) is no longer part of the confirmed state.
        if (reconcileRemoval) {
          this.rememberSavedItemMap(externalId, this.buildUpsertSnapshotMap(allGeneratedItems));
        }
        log.debug(
          `Blueprint DMS: Skipping upsert for ${externalId} — no items changed since last successful save`
        );
        // Edits that netted out to nothing (e.g. an edit and its undo before the save) are spent.
        settleUserEditMarks();
        return {
          externalId,
          name: blueprint.name || "Untitled Blueprint",
          // Nothing was written, so this is not a new edit time.
          lastOpened: storedLastOpened,
          createdBy: blueprint.createdBy || this.user,
          accessRights: blueprint.accessRights || [],
          ...visibilityAccessFields(blueprint),
        };
      }

      const lastEditedAt = stampLastEdited ? Date.now() : undefined;
      if (lastEditedAt !== undefined) {
        // Stamp a copy: `allGeneratedItems` (the saved-state baseline) must stay stamp-free.
        const rootKey = `${BLUEPRINT_SPACE}:${externalId}`;
        const stampedRoot = this.withRootProperties(
          allGeneratedItems.find((item) => this.upsertItemKey(item) === rootKey),
          {
            lastOpened: new Date(lastEditedAt).toISOString(),
            ...(options?.newBlueprint === true ? { isArchived: false } : {}),
          }
        );
        const withoutRoot = itemsToUpsert.filter((item) => this.upsertItemKey(item) !== rootKey);
        nodes = stampedRoot ? [stampedRoot, ...withoutRoot] : itemsToUpsert;
      } else {
        nodes = itemsToUpsert;
      }
      if (reconcile.clears.size > 0) {
        nodes = nodes.map((item) => {
          const cleared = reconcile.clears.get(this.upsertItemKey(item));
          return cleared ? withNullClears(item, cleared) : item;
        });
      }

      // Guard: check nodes (non-edge items) separately from edges.
      // Nodes should never exceed a fixed cap — unbounded node growth indicates a bug (e.g. stale binding accumulation).
      // Edges scale as O(shapes × ruleGroups) and are legitimate large numbers — no hard cap.
      const nodeCount = nodes.filter((n) => n.instanceType !== "edge").length;
      const edgeCount = nodes.length - nodeCount;
      const NODE_GUARD = 50_000;
      if (nodeCount > NODE_GUARD) {
        const msg = `Too many nodes generated (${nodeCount} nodes, ${edgeCount} edges, ${dedupedCount} total after dedup).`;
        log.error(`[BlueprintDMSService] ${msg}`);
        throw new Error(msg);
      }
      if (dedupedCount > 500_000) {
        // Safety ceiling for edge fan-out: if shapes × groups somehow produces >500k edges, something is wrong.
        const msg = `Total item count too high (${dedupedCount} after dedup).`;
        log.error(`[BlueprintDMSService] ${msg}`);
        throw new Error(msg);
      }

      // Batch upsert in chunks of 1000 to stay within API limits.
      const chunkSize = 1000;

      // Upsert nodes before edges so all edge targets exist and edges can run at higher concurrency.
      const nodeItems = nodes.filter((n) => n.instanceType !== "edge");
      const edgeItems = nodes.filter((n) => n.instanceType === "edge");
      /* v8 ignore start — defensive check: filter() is a strict partition, so this can't fire */
      if (nodeItems.length + edgeItems.length !== nodes.length) {
        throw new Error(
          `Blueprint DMS: node/edge split mismatch (${nodeItems.length} + ${edgeItems.length} != ${nodes.length}) — refusing to save with an inconsistent item split`
        );
      }
      /* v8 ignore end */

      const chunkArray = <T>(items: T[], size: number): T[][] => {
        const out: T[][] = [];
        for (let i = 0; i < items.length; i += size) {
          out.push(items.slice(i, i + size));
        }
        return out;
      };
      const nodeChunks = chunkArray(nodeItems, chunkSize);
      const edgeChunks = chunkArray(edgeItems, chunkSize);

      log.debug(
        `Blueprint DMS: Upserting ${nodeItems.length} node(s) in ${nodeChunks.length} chunk(s), then ${edgeItems.length} edge(s) in ${edgeChunks.length} chunk(s)`
      );

      const rejectedItems: { item: InstancesUpsertItem; message: string }[] = [];

      const upsertOneChunk = async (
        phase: "node" | "edge",
        chunk: InstancesUpsertItem[],
        chunkNumber: number,
        totalChunksInPhase: number
      ) => {
        if (chunk.length > chunkSize) {
          throw new Error(
            `Blueprint DMS ${phase} chunk ${chunkNumber} has ${chunk.length} items, which exceeds the limit of ${chunkSize}`
          );
        }

        const upsertItems = (items: InstancesUpsertItem[]) =>
          withDmsLeafRetry(`upsert ${phase} chunk ${chunkNumber}/${totalChunksInPhase}`, () =>
            this.client.instances.upsert({
              items,
              autoCreateDirectRelations: true,
              replace: false, // Merge with existing data
            })
          );

        // A 400 rejects the whole request. Split it until the rejected items are isolated, so
        // one bad item never stops everything else in its chunk from saving.
        const upsertIsolatingRejected = async (items: InstancesUpsertItem[]): Promise<void> => {
          try {
            await upsertItems(items);
          } catch (error: unknown) {
            if (!isBadRequest(error) || isBatchSizeError(error)) throw error;
            if (items.length === 1) {
              rejectedItems.push({
                item: items[0],
                message: error instanceof Error ? error.message : String(error),
              });
              return;
            }
            const mid = Math.ceil(items.length / 2);
            await upsertIsolatingRejected(items.slice(0, mid));
            await upsertIsolatingRejected(items.slice(mid));
          }
        };
        const upsertOnce = () => upsertIsolatingRejected(chunk);

        let conflictAttempt = 0;
        for (;;) {
          try {
            await upsertOnce();
            break;
          } catch (error: unknown) {
            if (isConcurrencyConflict(error) && conflictAttempt < 2) {
              conflictAttempt += 1;
              log.warn(
                `[Blueprint DMS] ${phase} chunk ${chunkNumber}/${totalChunksInPhase} upsert conflict (409); retry ${conflictAttempt}/2 after short backoff`
              );
              await sleep(200 * conflictAttempt);
              continue;
            }
            log.error(
              `Blueprint DMS: Failed to upsert ${phase} chunk ${chunkNumber}:`,
              error instanceof Error ? error.message : String(error)
            );

            if (isConcurrencyConflict(error)) {
              log.warn(
                `[Blueprint DMS] Concurrency conflict in ${phase} chunk ${chunkNumber}:`,
                error instanceof Error ? error.message : error,
                `(Request ID: ${(error as { requestId?: string }).requestId})`
              );
            }

            if (isBatchSizeError(error)) {
              throw new Error(
                `Blueprint DMS: API rejected chunk size of ${chunk.length} items. This indicates a batching logic error.`
              );
            }
            throw error;
          }
        }
      };

      const NODE_UPSERT_CONCURRENCY = 2;
      const EDGE_UPSERT_CONCURRENCY = 3;

      // Oversized shape configs go up before the nodes that point at them; only written shapes'.
      if (configFiles.uploads.length > 0) {
        await timed("save:upload-shape-configs", () =>
          runWithPool(configFiles.uploads, 3, (file) => this.uploadShapeConfigFile(file))
        );
      }

      // Nodes phase must fully complete (awaited) before the edges phase starts.
      const endUpsert = perfSpan("save:upsert");
      await runWithPool(nodeChunks, NODE_UPSERT_CONCURRENCY, (chunk, i) =>
        upsertOneChunk("node", chunk, i + 1, nodeChunks.length)
      );
      // Edges that point at a rejected node would only be rejected (or dangle) too.
      const rejectedNodeKeys = new Set(rejectedItems.map((r) => this.upsertItemKey(r.item)));
      const edgeChunksToWrite =
        rejectedNodeKeys.size === 0
          ? edgeChunks
          : chunkArray(
              edgeItems.filter((e) => {
                const edge = e as { startNode?: { space: string; externalId: string } };
                const start = edge.startNode;
                return !start || !rejectedNodeKeys.has(`${start.space}:${start.externalId}`);
              }),
              chunkSize
            );
      await runWithPool(edgeChunksToWrite, EDGE_UPSERT_CONCURRENCY, (chunk, i) =>
        upsertOneChunk("edge", chunk, i + 1, edgeChunksToWrite.length)
      );
      endUpsert();
      // A reparented drawing may now exist only in its wrapper's JSON. Do not remove its
      // previous CanvasShape until the replacement (including its edges) was accepted.
      // The reconcile deletes run either way; obsolete shapes wait for a save with nothing rejected.
      await this.runShapeRemovals(
        externalId,
        rejectedItems.length ? [reconcileRemoval] : [removeObsoleteShapes, reconcileRemoval],
        removalKeep
      );
      for (const file of configFiles.uploads) {
        const ref = this.shapeConfigRefInItems(allGeneratedItems, file);
        if (ref) this.loadedShapeConfigRefs.set(file.shapeExternalId, ref);
      }
      if (demotedGroups.length > 0) {
        await BlueprintDMSService.pruneUnwrittenRuleBindings(
          this.client,
          demotedGroups.flatMap((rg) => (rg.rules ?? []).map((rule) => rule.id)),
          new Set(allGeneratedItems.map((item) => this.upsertItemKey(item)))
        );
        for (const rg of demotedGroups) this.lastSavedGlobalRuleGroupMap.delete(rg.id);
      }
      this.rememberLocalOwnership(blueprint);
      this.rememberBlueprintName(externalId, blueprint.name || "Untitled Blueprint");

      // Rejected items stay dirty, so the next save tries them again.
      const rejectedKeys = new Set(rejectedItems.map((r) => this.upsertItemKey(r.item)));
      this.rememberSavedItemMap(
        externalId,
        this.buildUpsertSnapshotMap(
          rejectedKeys.size === 0
            ? allGeneratedItems
            : allGeneratedItems.filter((item) => !rejectedKeys.has(this.upsertItemKey(item)))
        )
      );
      this.rememberSavedRuleIdsForBlueprint(externalId, blueprint.ruleGroups || []);
      this.forgetPersistedInheritedRuleGroups(externalId, blueprint.shapeRuleGroups);
      if (!removeObsoleteShapes || !rejectedItems.length)
        this.rememberOrnateShapeIds(externalId, blueprint);
      this.persistedBlueprintIds.add(externalId);
      settleUserEditMarks();

      const rejectedShapes: RejectedShape[] = [];
      const rejectedShapeIds = new Set<string>();
      for (const { item, message } of rejectedItems) {
        const ornateShapeId = this.ornateIdByShapeExternalId.get(item.externalId);
        if (ornateShapeId) {
          if (!rejectedShapeIds.has(ornateShapeId)) {
            rejectedShapeIds.add(ornateShapeId);
            rejectedShapes.push({ ornateShapeId, message });
          }
          continue;
        }
        // Anything other than a canvas shape is part of the blueprint's structure; report it as
        // a failed save rather than silently keeping a half-saved blueprint.
        throw new Error(`DMS rejected ${item.externalId}: ${message}`);
      }
      if (rejectedShapes.length > 0) {
        log.warn(
          `[BlueprintDMSService] ${rejectedShapes.length} canvas shape(s) were rejected by DMS and left out of this save`,
          rejectedShapes
        );
      }

      return {
        ...(rejectedShapes.length > 0 ? { rejectedShapes } : {}),
        externalId,
        name: blueprint.name || "Untitled Blueprint",
        // Only a stamped save moves the time; otherwise report the stored one.
        lastOpened: lastEditedAt ?? storedLastOpened,
        createdBy: blueprint.createdBy || this.user,
        accessRights: blueprint.accessRights || [],
        ...visibilityAccessFields(blueprint),
      };
    } catch (error) {
      log.error("[BlueprintDMSService] Error saving blueprint:", error);
      // A partial write may have added rules the baseline doesn't know; re-check every group next save.
      if (blueprint.externalId && !(error instanceof BlueprintSaveSkippedError)) {
        this.lastSavedRuleIdsByBlueprintAndGroup.delete(blueprint.externalId);
      }

      // Note: CDF doesn't support transactions, so partial saves are possible
      // If save fails, some nodes might have been created successfully
      // Users should check the error and potentially retry or clean up manually
      log.warn(
        "[BlueprintDMSService] Save failed - some data might have been partially saved to CDF"
      );

      throw error;
    }
  }

  /**
   * Delete a blueprint and all related nodes
   */
  async delete(blueprintId: string, options?: BlueprintDeleteOptions): Promise<void> {
    try {
      if (BLUEPRINT_SCHEMA_NODE_EXTERNAL_IDS.has(blueprintId)) {
        throw new Error(`Refusing to delete blueprint schema node: ${blueprintId}`);
      }

      // First, retrieve the blueprint to get direct relation lists
      const blueprintResponse = await withDmsLeafRetry("retrieve blueprint node (delete)", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: DIGITAL_BLUEPRINT_VIEW.space,
                externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
                version: DIGITAL_BLUEPRINT_VIEW.version,
              },
            },
          ],
          items: [
            {
              externalId: blueprintId,
              space: BLUEPRINT_SPACE,
              instanceType: "node",
            },
          ],
        })
      );

      if (!blueprintResponse.items || blueprintResponse.items.length === 0) {
        // Do not complete successfully: callers (e.g. React Query) would treat this as a
        // successful delete while nothing was removed from DMS — only the optimistic UI updates.
        throw new Error(
          `Cannot delete blueprint: DigitalBlueprint instance was not returned for "${blueprintId}". It may be missing, not readable with the current view, or already removed.`
        );
      }

      const blueprintNode = assertCDFNode(blueprintResponse.items[0]);
      const blueprintProps = extractInstanceProps<DigitalBlueprintInstance>(
        blueprintNode,
        DIGITAL_BLUEPRINT_VIEW
      );

      const discardFailedCopy = options?.discardFailedCopy === true;
      if (!discardFailedCopy) {
        if (blueprintProps.isArchived !== true) {
          throw new Error("Only blueprints in Recently deleted can be deleted permanently");
        }
        if (this.user.role !== "superuser") {
          const owner = blueprintProps.createdBy
            ? await this.fetchUser(blueprintProps.createdBy.externalId)
            : undefined;
          if (
            this.user.role === "viewer" ||
            !this.isOwner(this.buildReferenceForCanvasData(blueprintProps, [], owner))
          ) {
            throw new Error("Only the owner or a superuser can delete a blueprint permanently");
          }
        }
      }

      // Collect all child node references (blueprint node is appended last — deleted after dependents)
      const itemsToDelete: InstancesDeleteItem[] = [];

      // Add smartTags (only if present)
      if (blueprintProps.smartTags && blueprintProps.smartTags.length > 0) {
        blueprintProps.smartTags.forEach((ref: DirectRelation) => {
          itemsToDelete.push({
            instanceType: "node" as const,
            externalId: ref.externalId,
            space: ref.space,
          });
        });
      }

      // Add backgroundFiles (only if present)
      if (blueprintProps.backgroundFiles && blueprintProps.backgroundFiles.length > 0) {
        blueprintProps.backgroundFiles.forEach((ref: DirectRelation) => {
          itemsToDelete.push({
            instanceType: "node" as const,
            externalId: ref.externalId,
            space: ref.space,
          });
        });
      }

      // Gather independent lists and archive comments concurrently before deleting (archiving reads shapes).
      type DeleteEdgeRef = { space: string; externalId: string; endNode?: { externalId?: string } };
      const startNode = { space: BLUEPRINT_SPACE, externalId: blueprintId };

      const shapesGatherPromise: Promise<DirectRelation[]> =
        blueprintProps.shapes && blueprintProps.shapes.length > 0
          ? this.listCanvasShapeRefsByBlueprintRelation(blueprintId)
          : Promise.resolve([]);

      const commentsArchivePromise = this.archiveCommentsOfDeletedBlueprint(
        blueprintId,
        blueprintProps
      );

      const ruleGroupEdgesPromise: Promise<DeleteEdgeRef[]> = listEdges<DeleteEdgeRef>(
        this.client,
        BLUEPRINT_HAS_RULE_GROUP_EDGE,
        startNode,
        { label: "list blueprint.hasRuleGroup edges (delete)" }
      ).catch((error) => {
        log.warn("[BlueprintDMSService] Failed to list rule group edges for delete:", error);
        return [] as DeleteEdgeRef[];
      });

      const [shapeRefsToDelete, , ruleGroupEdgeItems] = await Promise.all([
        shapesGatherPromise,
        commentsArchivePromise,
        ruleGroupEdgesPromise,
      ]);

      {
        const seenShapeKeys = new Set<string>();
        for (const ref of shapeRefsToDelete) {
          const key = `${ref.space}:${ref.externalId}`;
          if (seenShapeKeys.has(key)) {
            continue;
          }
          seenShapeKeys.add(key);
          itemsToDelete.push({
            instanceType: "node" as const,
            externalId: ref.externalId,
            space: ref.space,
          });
        }
      }

      // Add accessRights (only if present)
      if (blueprintProps.accessRights && blueprintProps.accessRights.length > 0) {
        blueprintProps.accessRights.forEach((ref: DirectRelation) => {
          itemsToDelete.push({
            instanceType: "node" as const,
            externalId: ref.externalId,
            space: ref.space,
          });
        });
      }

      // Rule groups: delete blueprint.hasRuleGroup and shape.hasRuleGroup edges, then group/rule nodes
      try {
        if (ruleGroupEdgeItems.length > 0) {
          const ruleGroupIds = [
            ...new Set(ruleGroupEdgeItems.map((e) => e.endNode?.externalId).filter(Boolean)),
          ] as string[];

          // Global groups are shared across blueprints — only delete the blueprint.hasRuleGroup edge for them.
          const isGlobalMap = new Map<string, boolean>();
          const RETRIEVE_CHUNK = 1000;
          const idChunks: string[][] = [];
          for (let i = 0; i < ruleGroupIds.length; i += RETRIEVE_CHUNK) {
            idChunks.push(ruleGroupIds.slice(i, i + RETRIEVE_CHUNK));
          }
          await runWithPool(idChunks, 3, async (chunk) => {
            try {
              const rgNodeRes = await withDmsLeafRetry(
                "retrieve rule groups for global check (delete, batched)",
                () =>
                  this.client.instances.retrieve({
                    sources: [
                      {
                        source: {
                          type: "view",
                          space: BLUEPRINT_RULE_GROUP_VIEW.space,
                          externalId: BLUEPRINT_RULE_GROUP_VIEW.externalId,
                          version: BLUEPRINT_RULE_GROUP_VIEW.version,
                        },
                      },
                    ],
                    items: chunk.map((gid) => ({
                      instanceType: "node" as const,
                      space: BLUEPRINT_SPACE,
                      externalId: gid,
                    })),
                  })
              );
              for (const item of rgNodeRes.items || []) {
                const rgNode = optionalCDFNodeAt([item], 0);
                if (!rgNode) continue;
                const props = extractInstanceProps<{ isGlobal?: boolean }>(
                  rgNode,
                  BLUEPRINT_RULE_GROUP_VIEW
                );
                isGlobalMap.set(rgNode.externalId, props.isGlobal === true);
              }
            } catch {
              // Leave unset for this chunk: a group whose flag is unknown is kept below. Deleting
              // one that turns out to be global would take it from every other blueprint.
            }
          });

          // Only groups confirmed as not global are deleted. Unknown ones are left behind.
          const nonGlobalIds = ruleGroupIds.filter((gid) => isGlobalMap.get(gid) === false);

          // 1. Delete shape.hasRuleGroup edges (paginated) before nodes
          if (shapeRefsToDelete.length > 0) {
            const shapeEdgeDeletes: InstancesDeleteItem[] = [];
            const START_NODE_CHUNK = 1000;
            for (let i = 0; i < shapeRefsToDelete.length; i += START_NODE_CHUNK) {
              const startChunk = shapeRefsToDelete.slice(i, i + START_NODE_CHUNK).map((ref) => ({
                space: ref.space,
                externalId: ref.externalId,
              }));
              try {
                let cursor: string | undefined;
                do {
                  const shapeRgEdges = await withDmsLeafRetry(
                    "list shape.hasRuleGroup edges (delete)",
                    () =>
                      this.client.instances.list({
                        instanceType: "edge",
                        filter: {
                          and: [
                            {
                              equals: {
                                property: ["edge", "type"],
                                value: SHAPE_HAS_RULE_GROUP_EDGE,
                              },
                            },
                            {
                              in: {
                                property: ["edge", "startNode"],
                                values: startChunk,
                              },
                            },
                          ],
                        },
                        limit: 1000,
                        cursor,
                      })
                  );
                  cursor = shapeRgEdges.nextCursor;
                  for (const e of shapeRgEdges.items || []) {
                    const edge = e as { space: string; externalId: string };
                    shapeEdgeDeletes.push({
                      instanceType: "edge",
                      space: edge.space,
                      externalId: edge.externalId,
                    });
                  }
                } while (cursor);
              } catch (error) {
                log.warn("[BlueprintDMSService] Failed to list shape.hasRuleGroup edges:", error);
              }
            }
            if (shapeEdgeDeletes.length > 0) {
              try {
                await deleteInstancesResilient(
                  (chunk) => this.client.instances.delete(chunk),
                  shapeEdgeDeletes,
                  { label: "delete shape.hasRuleGroup edges" }
                );
              } catch (error) {
                log.warn("[BlueprintDMSService] Failed to delete shape.hasRuleGroup edges:", error);
              }
            }
          }

          // 2. Delete blueprint.hasRuleGroup edges before nodes
          try {
            await deleteInstancesResilient(
              (chunk) => this.client.instances.delete(chunk),
              ruleGroupEdgeItems.map((e) => ({
                instanceType: "edge" as const,
                space: e.space,
                externalId: e.externalId,
              })),
              { label: "delete blueprint.hasRuleGroup edges" }
            );
          } catch (error) {
            log.warn("[BlueprintDMSService] Failed to delete blueprint.hasRuleGroup edges:", error);
          }

          // 3. Batched rule-group subtree delete for nonGlobalIds
          if (nonGlobalIds.length > 0) {
            await this.deleteRuleGroupSubtreesBatched(nonGlobalIds, blueprintId);
          }
        }
      } catch (error) {
        log.warn("[BlueprintDMSService] Failed to delete rule group graph:", error);
      }

      itemsToDelete.push({
        instanceType: "node" as const,
        externalId: blueprintId,
        space: BLUEPRINT_SPACE,
      });

      if (itemsToDelete.length > 0) {
        // Use resilient delete so large blueprints do not fail on a single timeout.
        await deleteInstancesResilient(
          (chunk) => this.client.instances.delete(chunk),
          itemsToDelete,
          { label: "delete blueprint nodes" }
        );
      }
      this.lastCanvasShapesByBlueprintId.delete(blueprintId);
    } catch (error) {
      log.error(`[BlueprintDMSService] Error deleting blueprint ${blueprintId}:`, error);
      throw error;
    }
  }

  /**
   * Check if the current user is the blueprint creator (owner).
   * Does not include superuser — use role checks separately.
   */
  isOwner(blueprint: BlueprintReference | BlueprintDefinition): boolean {
    return sameBlueprintUser(this.user, blueprint.createdBy);
  }

  /**
   * Check if user has access to a blueprint
   */
  getAccessRights(blueprint: BlueprintReference | BlueprintDefinition): AccessRightType {
    // Superusers have full write access to all blueprints
    if (this.user.role === "superuser") return "WRITE";

    // Check if user is the creator
    if (this.isOwner(blueprint)) {
      return "WRITE";
    }

    // Check explicit access rights
    const accessRight = blueprint.accessRights?.find((right) =>
      sameEmail(right.email, this.user.email)
    );
    if (accessRight) {
      return accessRight.access;
    }

    // Check visibility (new) or accessType (legacy)
    const visibility = resolveVisibility(blueprint);
    if (visibility === "PUBLIC") {
      return "READ";
    }
    // PROTECTED: accessible by any authenticated user with a direct link, but not listed
    if (visibility === "PROTECTED") {
      return "READ";
    }

    return "NONE";
  }

  /** View property path for BlueprintRule.ruleGroup (direct relation filter). */
  private blueprintRuleRuleGroupFilterPath(): string[] {
    return [
      BLUEPRINT_SPACE,
      `${BLUEPRINT_RULE_VIEW.externalId}/${BLUEPRINT_RULE_VIEW.version}`,
      "ruleGroup",
    ];
  }

  private static readonly RULE_SUBTREE_GROUP_CHUNK = 100;
  private static readonly RULE_SUBTREE_RULE_CHUNK = 200;

  /**
   * Collects delete references for a set of BlueprintRule nodes: bindings, typed outputs, and the rules.
   */
  private async collectRuleSubtreeRefs(ruleNodes: CDFNode[]): Promise<{
    bindingDeletes: InstancesDeleteItem[];
    outputDeletes: InstancesDeleteItem[];
    ruleDeletes: InstancesDeleteItem[];
  }> {
    const ruleDeletes: InstancesDeleteItem[] = [];
    const outputDeletes: InstancesDeleteItem[] = [];
    const ruleIds: string[] = [];

    for (const node of ruleNodes) {
      const r = extractInstanceProps<BlueprintRuleInstance>(node, BLUEPRINT_RULE_VIEW);
      const ruleSpace =
        (node as { space?: string }).space && String((node as { space?: string }).space).length > 0
          ? String((node as { space?: string }).space)
          : BLUEPRINT_SPACE;
      const ext = r.externalId || (node as { externalId?: string }).externalId;
      if (!ext) continue;
      ruleDeletes.push({
        instanceType: "node",
        space: ruleSpace,
        externalId: ext,
      });
      ruleIds.push(ext);

      const outRef = r.outputTyped;
      if (outRef?.externalId) {
        outputDeletes.push({
          instanceType: "node",
          space: outRef.space || BLUEPRINT_SPACE,
          externalId: outRef.externalId,
        });
      }
    }

    const bindingDeletes: InstancesDeleteItem[] = [];
    const bindingPath = blueprintRuleBindingRuleFilterPath();
    for (let i = 0; i < ruleIds.length; i += BlueprintDMSService.RULE_SUBTREE_RULE_CHUNK) {
      const ruleChunk = ruleIds.slice(i, i + BlueprintDMSService.RULE_SUBTREE_RULE_CHUNK);
      const ruleRefs = ruleChunk.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id }));
      try {
        let cursor: string | undefined;
        do {
          const bindRes = await withDmsLeafRetry("list bindings for rules (delete, batched)", () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_BINDING_VIEW.space,
                    externalId: BLUEPRINT_RULE_BINDING_VIEW.externalId,
                    version: BLUEPRINT_RULE_BINDING_VIEW.version,
                  },
                },
              ],
              filter: {
                in: {
                  property: bindingPath,
                  values: ruleRefs,
                },
              },
              limit: 1000,
              cursor,
            })
          );
          cursor = bindRes.nextCursor;
          for (const b of bindRes.items || []) {
            const bindingNode = b as { space: string; externalId: string };
            bindingDeletes.push({
              instanceType: "node",
              space: bindingNode.space,
              externalId: bindingNode.externalId,
            });
          }
        } while (cursor);
      } catch (error) {
        log.warn("[BlueprintDMSService] collectRuleSubtreeRefs: binding list failed", error);
      }
    }

    return { bindingDeletes, outputDeletes, ruleDeletes };
  }

  /**
   * Batched collector for rule-group subtrees:
   * Paginated `in` lists (100 groups / 200 rules per chunk) for:
   * - BlueprintRuleGroupConfig by ruleGroup (scoped to blueprint when given, exactly as deleteBlueprintRuleGroupSubtree does today)
   * - BlueprintRule by ruleGroup
   * - BlueprintRuleBinding by rule
   * - BlueprintRuleOutput from rule.outputTyped
   * - BlueprintRuleGroup nodes
   */
  private async collectRuleGroupSubtreeRefs(
    groupIds: string[],
    scopedToBlueprintId?: string
  ): Promise<{
    bindingDeletes: InstancesDeleteItem[];
    outputDeletes: InstancesDeleteItem[];
    ruleDeletes: InstancesDeleteItem[];
    configDeletes: InstancesDeleteItem[];
    groupDeletes: InstancesDeleteItem[];
  }> {
    const configDeletes: InstancesDeleteItem[] = [];
    const ruleNodes: CDFNode[] = [];
    const ruleGroupPath = this.blueprintRuleRuleGroupFilterPath();

    for (let i = 0; i < groupIds.length; i += BlueprintDMSService.RULE_SUBTREE_GROUP_CHUNK) {
      const groupChunk = groupIds.slice(i, i + BlueprintDMSService.RULE_SUBTREE_GROUP_CHUNK);
      const groupRefs = groupChunk.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id }));

      // Configs
      const groupInFilter = {
        in: {
          property: [
            BLUEPRINT_SPACE,
            `${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version}`,
            "ruleGroup",
          ] as [string, string, string],
          values: groupRefs,
        },
      };
      const cfgFilter = scopedToBlueprintId
        ? {
            and: [
              groupInFilter,
              {
                equals: {
                  property: blueprintRuleGroupConfigBlueprintFilterPath(),
                  value: { space: BLUEPRINT_SPACE, externalId: scopedToBlueprintId },
                },
              },
            ],
          }
        : groupInFilter;

      try {
        let cursor: string | undefined;
        do {
          const cfgRes = await withDmsLeafRetry("list ruleGroup configs (delete, batched)", () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.space,
                    externalId: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId,
                    version: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version,
                  },
                },
              ],
              filter: cfgFilter,
              limit: 1000,
              cursor,
            })
          );
          cursor = cfgRes.nextCursor;
          for (const item of cfgRes.items || []) {
            const n = item as { space: string; externalId: string };
            configDeletes.push({
              instanceType: "node",
              space: n.space,
              externalId: n.externalId,
            });
          }
        } while (cursor);
      } catch (error) {
        log.warn("[BlueprintDMSService] collectRuleGroupSubtreeRefs: config list failed", error);
      }

      // Rules
      try {
        let cursor: string | undefined;
        do {
          const rulesRes = await withDmsLeafRetry(
            "list rules for ruleGroup (delete, batched)",
            () =>
              this.client.instances.list({
                instanceType: "node",
                sources: [
                  {
                    source: {
                      type: "view",
                      space: BLUEPRINT_RULE_VIEW.space,
                      externalId: BLUEPRINT_RULE_VIEW.externalId,
                      version: BLUEPRINT_RULE_VIEW.version,
                    },
                  },
                ],
                filter: {
                  in: {
                    property: ruleGroupPath,
                    values: groupRefs,
                  },
                },
                limit: 1000,
                cursor,
              })
          );
          cursor = rulesRes.nextCursor;
          ruleNodes.push(...assertCDFNodes(rulesRes.items || []));
        } while (cursor);
      } catch (error) {
        log.warn("[BlueprintDMSService] collectRuleGroupSubtreeRefs: rules list failed", error);
      }
    }

    const { bindingDeletes, outputDeletes, ruleDeletes } =
      await this.collectRuleSubtreeRefs(ruleNodes);

    const groupDeletes: InstancesDeleteItem[] = groupIds.map((id) => ({
      instanceType: "node",
      space: BLUEPRINT_SPACE,
      externalId: id,
    }));

    return { bindingDeletes, outputDeletes, ruleDeletes, configDeletes, groupDeletes };
  }

  /**
   * Batched rule-group subtree delete: deletes bindings, outputs, rules, configs, then group nodes
   * in ONE resilient delete operation.
   */
  private async deleteRuleGroupSubtreesBatched(
    groupIds: string[],
    scopedToBlueprintId?: string
  ): Promise<void> {
    if (groupIds.length === 0) return;
    const { bindingDeletes, outputDeletes, ruleDeletes, configDeletes, groupDeletes } =
      await this.collectRuleGroupSubtreeRefs(groupIds, scopedToBlueprintId);
    const allDeletes = [
      ...bindingDeletes,
      ...outputDeletes,
      ...ruleDeletes,
      ...configDeletes,
      ...groupDeletes,
    ];
    if (allDeletes.length > 0) {
      await deleteInstancesResilient((chunk) => this.client.instances.delete(chunk), allDeletes, {
        label: "delete rule groups subtree",
      });
    }
  }

  /**
   * Batched rules delete for orphan rules: deletes bindings, outputs, and rules (not the group).
   */
  private async deleteRulesSubtree(ruleNodes: CDFNode[]): Promise<void> {
    if (ruleNodes.length === 0) return;
    const { bindingDeletes, outputDeletes, ruleDeletes } =
      await this.collectRuleSubtreeRefs(ruleNodes);
    const allDeletes = [...bindingDeletes, ...outputDeletes, ...ruleDeletes];
    if (allDeletes.length > 0) {
      await deleteInstancesResilient((chunk) => this.client.instances.delete(chunk), allDeletes, {
        label: "delete rules subtree",
      });
    }
  }

  /**
   * Removes this blueprint's links to rule groups without deleting the groups or their rules
   * (global reuse / Global Rule Library): the per-blueprint configs and this blueprint's
   * shape.hasRuleGroup edges. All removed groups are handled in a few batched requests; one
   * round of list + delete per group took ~35 s for a 48-group bundle.
   */
  private async unlinkRuleGroupsFromBlueprint(
    blueprintExternalId: string,
    ruleGroupExternalIds: string[],
    blueprint: BlueprintDefinition
  ): Promise<void> {
    const GROUP_IN_CHUNK = 100;
    const START_NODE_IN_CHUNK = 1000;
    const groupRefs = ruleGroupExternalIds.map((externalId) => ({
      space: BLUEPRINT_SPACE,
      externalId,
    }));
    const chunks = <T>(items: T[], size: number): T[][] => {
      const out: T[][] = [];
      for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
      return out;
    };
    const deleteInChunks = async (items: InstancesDeleteItem[], what: string): Promise<void> => {
      for (const chunk of chunks(items, 1000)) {
        try {
          await withDmsLeafRetry(`delete ${what} (unlink)`, () =>
            this.client.instances.delete(chunk)
          );
        } catch (error) {
          log.warn(
            `[BlueprintDMSService] unlinkRuleGroupsFromBlueprint: ${what} delete failed`,
            error
          );
          // The save must fail (and retry) rather than report a group as removed.
          throw error;
        }
      }
    };

    const configDeletes: InstancesDeleteItem[] = [];
    for (const groupChunk of chunks(groupRefs, GROUP_IN_CHUNK)) {
      try {
        let cursor: string | undefined;
        do {
          const res = await withDmsLeafRetry("list ruleGroup configs for blueprint (unlink)", () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.space,
                    externalId: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId,
                    version: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version,
                  },
                },
              ],
              filter: {
                and: [
                  {
                    equals: {
                      property: blueprintRuleGroupConfigBlueprintFilterPath(),
                      value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
                    },
                  },
                  {
                    in: {
                      property: [
                        BLUEPRINT_SPACE,
                        `${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId}/${BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version}`,
                        "ruleGroup",
                      ],
                      values: groupChunk,
                    },
                  },
                ],
              },
              limit: 1000,
              cursor,
            })
          );
          cursor = res.nextCursor;
          for (const n of (res.items || []) as Array<{ space: string; externalId: string }>) {
            configDeletes.push({ instanceType: "node", space: n.space, externalId: n.externalId });
          }
        } while (cursor);
      } catch (error) {
        log.warn("[BlueprintDMSService] unlinkRuleGroupsFromBlueprint: config list failed", error);
        throw error;
      }
    }
    await deleteInChunks(configDeletes, "ruleGroup configs");

    // Only this blueprint's shapes: filtering on startNode keeps library groups (linked from
    // many blueprints) from listing every other blueprint's edges.
    const ornateIds = flattenOrnateExport(blueprint.ornateShapes || [])
      .map(
        (raw) =>
          (raw as { attrs?: { id?: string }; id?: string }).attrs?.id ?? (raw as { id?: string }).id
      )
      .filter((id): id is string => !!id);
    const shapeRefs = (
      await runWithPool(ornateIds, 50, (id) =>
        buildCanvasShapeDmsExternalId(blueprintExternalId, String(id))
      )
    ).map((externalId) => ({ space: BLUEPRINT_SPACE, externalId }));

    const edgeDeletes: InstancesDeleteItem[] = [];
    for (const startChunk of chunks(shapeRefs, START_NODE_IN_CHUNK)) {
      for (const groupChunk of chunks(groupRefs, GROUP_IN_CHUNK)) {
        try {
          let cursor: string | undefined;
          do {
            const res = await withDmsLeafRetry("list shape.hasRuleGroup edges (unlink)", () =>
              this.client.instances.list({
                instanceType: "edge",
                filter: {
                  and: [
                    { equals: { property: ["edge", "type"], value: SHAPE_HAS_RULE_GROUP_EDGE } },
                    { in: { property: ["edge", "endNode"], values: groupChunk } },
                    { in: { property: ["edge", "startNode"], values: startChunk } },
                  ],
                },
                limit: 1000,
                cursor,
              })
            );
            cursor = res.nextCursor;
            for (const e of (res.items || []) as Array<{ space: string; externalId: string }>) {
              edgeDeletes.push({ instanceType: "edge", space: e.space, externalId: e.externalId });
            }
          } while (cursor);
        } catch (error) {
          log.warn(
            "[BlueprintDMSService] unlinkRuleGroupsFromBlueprint: shape edge list failed",
            error
          );
          throw error;
        }
      }
    }
    await deleteInChunks(edgeDeletes, "shape.hasRuleGroup edges");
  }

  /**
   * Removes rule groups that are no longer on the blueprint, then drops all
   * blueprint.hasRuleGroup edges so save can recreate them.
   */
  private async syncRuleGroupsBeforeSave(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<void> {
    const desiredIds = new Set((blueprint.ruleGroups || []).map((rs) => rs.id));
    const startNode = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
    // All edges, paged: a blueprint can have more than one page of groups. A failed list throws,
    // so the save fails and retries instead of skipping the unlink.
    const items = await listEdges(this.client, BLUEPRINT_HAS_RULE_GROUP_EDGE, startNode, {
      label: "list blueprint.hasRuleGroup edges (sync)",
    });
    const previousIds = new Set(
      items.map((e) => e.endNode?.externalId).filter(Boolean) as string[]
    );

    // Note: no zero-groups guard here. The Phase B partial-load scenario this was designed for
    // was removed when phased loading was reverted to a single load call. The guard blocked
    // legitimate "delete bundle whose groups are the only groups on this blueprint" operations:
    // groups would survive in DMS and reappear as ungrouped on reload.

    const removed = [...previousIds].filter((id) => !desiredIds.has(id));
    // Groups the user removed whose edge the list did not return (it can lag a fresh write). A
    // group the blueprint has again is no longer removed.
    const knownRemoved = this.removedRuleGroupIdsByBlueprintId.get(blueprintExternalId);
    if (knownRemoved) {
      for (const id of [...knownRemoved]) if (desiredIds.has(id)) knownRemoved.delete(id);
    }
    const removedByName = [...(knownRemoved ?? [])].filter((id) => !previousIds.has(id));

    // Warn when a single save would remove a large fraction of rule groups — helps diagnose
    // accidental state loss without blocking legitimate "delete many groups" operations.
    if (removed.length > 0 && previousIds.size > 0) {
      const pct = Math.round((removed.length / previousIds.size) * 100);
      if (pct >= 50) {
        log.warn(
          `[BlueprintDMSService] syncRuleGroupsBeforeSave: removing ${removed.length}/${previousIds.size} (${pct}%) rule groups for blueprint ${blueprintExternalId} — verify this is intentional`,
          { desired: [...desiredIds], removed }
        );
      }
    }

    if (removed.length + removedByName.length > 0) {
      // Unlinking happens outside the upsert list; it still counts as a change to the blueprint.
      this.structuralWritesThisSave += removed.length + removedByName.length;
      await this.unlinkRuleGroupsFromBlueprint(
        blueprintExternalId,
        [...removed, ...removedByName],
        blueprint
      );
    }
    if (removedByName.length > 0) {
      // This blueprint's own link edge and config node, by the ids the save writes them under.
      // Deleting an instance that does not exist is not an error in DMS.
      const byName: InstancesDeleteItem[] = [];
      for (const id of removedByName) {
        const { configExtId, edgeExtId } = await ruleGroupLinkIds(blueprintExternalId, id);
        byName.push({
          instanceType: "edge",
          space: BLUEPRINT_SPACE,
          externalId: edgeExtId,
        });
        byName.push({
          instanceType: "node",
          space: BLUEPRINT_SPACE,
          externalId: configExtId,
        });
      }
      await withDmsLeafRetry("delete removed rule group links by id (sync)", () =>
        this.client.instances.delete(byName)
      );
    }
    // Only delete edges for removed groups; deleting kept edges would leave a concurrent reload seeing 0 groups.
    const removedEdges = items.filter(
      (e) => e.endNode?.externalId && removed.includes(e.endNode.externalId)
    );
    if (removedEdges.length > 0) {
      await withDmsLeafRetry("delete blueprint.hasRuleGroup edges (sync)", () =>
        this.client.instances.delete(
          removedEdges.map((e) => ({
            instanceType: "edge" as const,
            space: e.space,
            externalId: e.externalId,
          }))
        )
      );
    }
    // Every removal went out (a failure above throws and keeps the names).
    for (const id of [...removed, ...removedByName]) knownRemoved?.delete(id);
    if (knownRemoved?.size === 0) this.removedRuleGroupIdsByBlueprintId.delete(blueprintExternalId);
  }

  /**
   * Drops blueprint↔bundle links for bundles removed from this blueprint; deletes
   * BlueprintRuleBundleConfig only. Bundle nodes and bundle↔group edges stay for reuse.
   */
  private async syncRuleBundlesBeforeSave(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<void> {
    const desiredIds = new Set((blueprint.ruleBundles || []).map((b) => b.id));
    const startNode = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
    let items: Array<{
      space: string;
      externalId: string;
      endNode?: { externalId?: string };
    }>;
    try {
      items = await listEdges(this.client, BLUEPRINT_HAS_RULE_BUNDLE_EDGE, startNode, {
        label: "list blueprint.hasRuleBundle edges (sync)",
      });
    } catch (error) {
      log.warn("[BlueprintDMSService] syncRuleBundlesBeforeSave: could not list edges", error);
      return;
    }
    const previousIds = new Set(
      items.map((e) => e.endNode?.externalId).filter(Boolean) as string[]
    );

    // Note: no zero-bundles guard here (unlike syncRuleGroupsBeforeSave).
    // Bundles are optional cosmetic containers — a blueprint with 0 bundles is a valid user state
    // (e.g., user deleted the last bundle). Blocking deletion when desiredIds=0 prevents
    // the last bundle from ever being removed from a blueprint.

    const removed = [...previousIds].filter((id) => !desiredIds.has(id));
    this.structuralWritesThisSave += removed.length;
    for (const bundleId of removed) {
      try {
        const cfgRes = await withDmsLeafRetry("list bundle config (sync-remove)", () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.space,
                  externalId: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId,
                  version: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version,
                },
              },
            ],
            filter: {
              and: [
                {
                  equals: {
                    property: blueprintRuleBundleConfigBlueprintFilterPath(),
                    value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
                  },
                },
                {
                  equals: {
                    property: blueprintRuleBundleConfigRuleBundleFilterPath(),
                    value: { space: BLUEPRINT_SPACE, externalId: bundleId },
                  },
                },
              ],
            },
            limit: 50,
          })
        );
        const cfgs = cfgRes.items || [];
        if (cfgs.length > 0) {
          await this.client.instances.delete(
            cfgs.map((n: { space: string; externalId: string }) => ({
              instanceType: "node" as const,
              space: n.space,
              externalId: n.externalId,
            }))
          );
        }
      } catch (error) {
        log.warn(
          `[BlueprintDMSService] syncRuleBundlesBeforeSave: config cleanup failed for ${bundleId}`,
          error
        );
      }
    }
    // Only delete edges for removed bundles; deleting kept edges would unlink them if a reload happened mid-save.
    const removedBundleEdges = items.filter(
      (e) => e.endNode?.externalId && removed.includes(e.endNode.externalId)
    );
    if (removedBundleEdges.length > 0) {
      try {
        await this.client.instances.delete(
          removedBundleEdges.map((e) => ({
            instanceType: "edge" as const,
            space: e.space,
            externalId: e.externalId,
          }))
        );
      } catch (error) {
        log.warn("[BlueprintDMSService] syncRuleBundlesBeforeSave: edge delete failed", error);
      }
    }
  }

  /**
   * Collect ornate shape ids from an export tree (attrs.id or shape.id, recursive).
   */
  private persistedShapeIds(blueprint: BlueprintDefinition): Set<string> {
    const ids = new Set<string>();
    const walk = (nodes: OrnateExportShape[] | undefined): void => {
      for (const shape of nodes || []) {
        if (isEphemeralOrnateExportShape(shape as OrnateShapeObject)) continue;
        const ornateShapeId = shape.attrs?.id ?? shape.id;
        if (typeof ornateShapeId === "string" && ornateShapeId.length > 0) {
          ids.add(ornateShapeId);
        }
        if (this.shouldFlattenShape(shape, blueprint)) {
          walk(shape.children);
        }
      }
    };
    walk(blueprint.ornateShapes);
    return ids;
  }

  private collectOrnateShapeIdsFromExport(shapes: OrnateExportShape[] | undefined): Set<string> {
    const ids = new Set<string>();
    const walk = (nodes: OrnateExportShape[] | undefined): void => {
      for (const shape of nodes || []) {
        const ornateShapeId = shape.attrs?.id ?? shape.id;
        if (typeof ornateShapeId === "string" && ornateShapeId.length > 0) {
          ids.add(ornateShapeId);
        }
        if (Array.isArray(shape.children) && shape.children.length > 0) {
          walk(shape.children);
        }
      }
    };
    walk(shapes);
    return ids;
  }

  private recordBindingRead(blueprintId: string, node: unknown, ruleId: string): void {
    const n = node as { space?: string; externalId?: string };
    if (!n.externalId) return;
    this.recordLoadRead(blueprintId, {
      instanceType: "node",
      space: n.space ?? BLUEPRINT_SPACE,
      externalId: n.externalId,
      sources: [
        {
          source: {
            space: BLUEPRINT_RULE_BINDING_VIEW.space,
            externalId: BLUEPRINT_RULE_BINDING_VIEW.externalId,
            version: BLUEPRINT_RULE_BINDING_VIEW.version,
          },
          properties: { rule: { space: BLUEPRINT_SPACE, externalId: ruleId } },
        },
      ],
    });
  }

  /** Notes an instance the running load read (shape edge, bundle member edge, binding). */
  private recordLoadRead(blueprintId: string, item: BaselineItem): void {
    this.loadReadInstances.get(blueprintId)?.push(item);
  }

  /**
   * Adds to a freshly primed baseline what the load read under ids the builder does not produce
   * (legacy edge and binding ids), so the next save sees them and can delete them. Bindings count
   * only for the blueprint's own rules and bundle edges only for its own bundles.
   */
  private addLoadedOnlyInstances(
    blueprintId: string,
    definition: BlueprintDefinition,
    baseline: Map<string, string>
  ): void {
    const read = this.loadReadInstances.get(blueprintId) ?? [];
    if (read.length === 0) return;
    const superuser = this.user.role === "superuser";
    const localRuleIds = new Set<string>();
    for (const group of definition.ruleGroups ?? []) {
      if (isLibraryOwned(group.isGlobal, this.groupOwnership.known(group.id), superuser)) continue;
      for (const rule of group.rules ?? []) localRuleIds.add(rule.id);
    }
    const localBundleIds = new Set(
      (definition.ruleBundles ?? [])
        .filter((b) => !isLibraryOwned(b.isGlobal, this.bundleOwnership.known(b.id), superuser))
        .map((b) => b.id)
    );
    for (const item of read) {
      const key = `${item.space}:${item.externalId}`;
      if (baseline.has(key)) continue;
      if (item.instanceType === "node") {
        const rule = item.sources?.[0]?.properties?.rule as { externalId?: string } | undefined;
        if (!rule?.externalId || !localRuleIds.has(rule.externalId)) continue;
      } else if (item.type?.externalId === BUNDLE_HAS_RULE_GROUP_EDGE.externalId) {
        if (!item.startNode || !localBundleIds.has(item.startNode.externalId)) continue;
      }
      baseline.set(key, loadedOnlyBaselineEntry(item));
    }
  }

  /** Baseline for delta deletes: every CanvasShape row the load read. */
  private rememberLoadedShapeRows(blueprintId: string, shapes: CanvasShapeInstance[]): void {
    this.lastSavedOrnateShapeIdsByBlueprintId.set(
      blueprintId,
      new Set(shapes.map((shape) => this.getOrnateShapeIdFromCanvasShape(shape)))
    );
  }

  private rememberOrnateShapeIds(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): void {
    const ids = this.persistedShapeIds(blueprint);
    for (const id of this.shapesToKeepByBlueprintId.get(blueprintExternalId) ?? []) ids.add(id);
    this.lastSavedOrnateShapeIdsByBlueprintId.set(blueprintExternalId, ids);
    this.rememberSavedOrnateShapes(blueprintExternalId, blueprint.ornateShapes);
  }

  private rememberSavedOrnateShapes(
    blueprintExternalId: string,
    ornateShapes: OrnateExportShape[] | undefined
  ): void {
    const shapes = this.lastSavedOrnateShapesByBlueprintId;
    shapes.delete(blueprintExternalId);
    shapes.set(blueprintExternalId, ornateShapes ?? []);
    if (shapes.size > BlueprintDMSService.MAX_LAST_SAVED_BLUEPRINT_BASELINES) {
      const oldestKey = shapes.keys().next().value;
      if (oldestKey !== undefined) shapes.delete(oldestKey);
    }
  }

  /**
   * Refuses a save whose canvas export lost shapes the user did not delete (a PDF still rendering,
   * a partial load). Runs before the save writes anything, so a refusal leaves DMS untouched.
   *
   * The rule: with more than 50 shapes in DMS, an export under 95% of them is refused unless the
   * save carries a user edit. Shapes only leave a loaded canvas through user actions, and each one
   * is an undo step that marks a user edit (`markUserEdit`), so those removals, however large, pass.
   * Shapes the page deliberately keeps (`shapesToKeepByBlueprintId`) count as present. If the shape
   * listing fails the check cannot be made, and the save proceeds as it always did.
   */
  private async assertShapeExportComplete(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition,
    context: { isUserEditSave: boolean; newBlueprint: boolean }
  ): Promise<void> {
    if (context.newBlueprint || context.isUserEditSave) return;
    const exportedIds = this.persistedShapeIds(blueprint);
    for (const id of this.shapesToKeepByBlueprintId.get(blueprintExternalId) ?? []) {
      exportedIds.add(id);
    }
    const exportShapeCount = Math.max(
      countFlatOrnateShapes(blueprint.ornateShapes),
      exportedIds.size
    );
    // A trustworthy in-session baseline that the export does not shrink below means it can't be
    // incomplete relative to what we know exists: skip the shape-ref listing (~1.3s).
    const baseline = this.lastSavedOrnateShapeIdsByBlueprintId.get(blueprintExternalId);
    const baselineShapeCount = baseline?.size ?? 0;
    if (baselineShapeCount > 0 && exportShapeCount >= baselineShapeCount) return;

    let dmsShapeCount: number;
    try {
      dmsShapeCount = (await this.listCanvasShapeRefsByBlueprintRelation(blueprintExternalId))
        .length;
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] Could not verify DMS shape count before save; proceeding",
        error
      );
      return;
    }
    if (isIncompleteShapeSave(exportShapeCount, dmsShapeCount)) {
      const msg = `Skipping save: canvas export looks incomplete (${exportShapeCount} flat shapes vs ${dmsShapeCount} in DMS)`;
      log.warn(`[BlueprintDMSService] ${msg}`, { externalId: blueprintExternalId });
      throw new BlueprintSaveSkippedError(msg);
    }
  }

  /**
   * Deletes CanvasShape instances (and shape.hasRuleGroup edges) that no longer exist in
   * blueprint.ornateShapes. Load merges shapes by blueprint back-reference, so orphans must
   * be removed from DMS — not only dropped from DigitalBlueprint.shapes on upsert.
   */
  private async syncCanvasShapesBeforeSave(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<ShapeRemoval | undefined> {
    await this.recordRemovedShapesOnComments(blueprintExternalId, blueprint);
    const currentOrnateShapeIds = this.persistedShapeIds(blueprint);
    for (const id of this.shapesToKeepByBlueprintId.get(blueprintExternalId) ?? []) {
      currentOrnateShapeIds.add(id);
    }
    const previousOrnateIds = this.lastSavedOrnateShapeIdsByBlueprintId.get(blueprintExternalId);

    // Fast path: this reconciliation only DELETES canvas shapes that were removed from the export.
    // When we have an in-session baseline (load-prime or a prior save) and no shape id was removed
    // (renames, add-only edits), there is nothing to delete — skip the full shape-ref listing and
    // the per-shape external-id hashing entirely. This was ~1.4s of every save.
    if (previousOrnateIds && previousOrnateIds.size > 0) {
      let hasRemovals = false;
      for (const id of previousOrnateIds) {
        if (!currentOrnateShapeIds.has(id)) {
          hasRemovals = true;
          break;
        }
      }
      if (!hasRemovals) {
        return;
      }
    }

    const expectedShapeExternalIds = new Set<string>();
    for (const ornateId of currentOrnateShapeIds) {
      const externalId = await buildCanvasShapeDmsExternalId(blueprintExternalId, ornateId);
      expectedShapeExternalIds.add(externalId);
    }

    const existingRefs = await this.listCanvasShapeRefsByBlueprintRelation(blueprintExternalId);
    let refsToDelete: Array<{ externalId: string; space: string }>;
    let deleteMode: "delta" | "full-reconcile";
    const removedOrnateIds: string[] = [];

    if (previousOrnateIds && previousOrnateIds.size > 0) {
      deleteMode = "delta";
      for (const id of previousOrnateIds) {
        if (!currentOrnateShapeIds.has(id)) {
          removedOrnateIds.push(id);
        }
      }
      const removedExternalIds = new Set<string>();
      for (const ornateId of removedOrnateIds) {
        removedExternalIds.add(await buildCanvasShapeDmsExternalId(blueprintExternalId, ornateId));
      }
      refsToDelete = existingRefs.filter((ref) => removedExternalIds.has(ref.externalId));
    } else {
      deleteMode = "full-reconcile";
      refsToDelete = existingRefs.filter((ref) => !expectedShapeExternalIds.has(ref.externalId));
    }

    // A shape whose config file could not be read is not on the canvas, but it was not removed.
    refsToDelete = refsToDelete.filter(
      (ref) => !this.unloadableShapeExternalIds.has(ref.externalId)
    );

    // Safety: full-reconcile only — never bulk-delete when canvas export is incomplete (e.g. PDF loading).
    const MAX_SHAPE_DELETES_PER_SAVE = 10;
    const exportLooksPartial =
      existingRefs.length > 0 && expectedShapeExternalIds.size < existingRefs.length * 0.95;
    if (deleteMode === "full-reconcile" && refsToDelete.length > MAX_SHAPE_DELETES_PER_SAVE) {
      log.warn(
        `[BlueprintDMSService] syncCanvasShapesBeforeSave: skipping bulk delete — would delete ${refsToDelete.length} shape(s) (client export ${expectedShapeExternalIds.size}, DMS ${existingRefs.length}). Max ${MAX_SHAPE_DELETES_PER_SAVE} deletes per save.`
      );
      return;
    }
    if (exportLooksPartial && refsToDelete.length > 0 && deleteMode === "full-reconcile") {
      log.warn(
        `[BlueprintDMSService] syncCanvasShapesBeforeSave: export looks partial (${expectedShapeExternalIds.size}/${existingRefs.length}) — applying ${refsToDelete.length} targeted delete(s)`
      );
    }

    if (!this.lastSavedOrnateShapesByBlueprintId.has(blueprintExternalId)) {
      await this.recordShapesBeingDeletedOnComments(
        blueprintExternalId,
        refsToDelete,
        blueprint.ornateShapes
      );
    }

    if (refsToDelete.length === 0) {
      return;
    }

    const itemsToDelete: InstancesDeleteItem[] = refsToDelete.map((ref) => ({
      instanceType: "node" as const,
      externalId: ref.externalId,
      space: ref.space,
    }));

    // Delete shape.hasRuleGroup edges for removed shapes (batch, same pattern as blueprint delete)
    try {
      const shapeRgEdges = await listEdges(
        this.client,
        SHAPE_HAS_RULE_GROUP_EDGE,
        {
          in: refsToDelete.map((ref) => ({
            space: ref.space,
            externalId: ref.externalId,
          })),
        },
        { label: "list shape.hasRuleGroup edges (sync-delete)" }
      );
      for (const edge of shapeRgEdges) {
        itemsToDelete.push({
          instanceType: "edge" as const,
          externalId: edge.externalId,
          space: edge.space,
        });
      }
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] syncCanvasShapesBeforeSave: shape.hasRuleGroup edge list failed",
        error
      );
    }

    this.structuralWritesThisSave += refsToDelete.length;
    return async (keep) => {
      const items = itemsToDelete.filter((item) => !keep.has(`${item.space}:${item.externalId}`));
      // Large deletes (e.g. everything selected) time out (408) in 1000-item requests; small
      // pooled chunks that split on timeout get through.
      await deleteInstancesResilient((chunk) => this.client.instances.delete(chunk), items, {
        label: "delete canvas shapes",
      });
      log.info(
        `[BlueprintDMSService] Deleted ${refsToDelete.length} removed canvas shape(s) and related edges`
      );
      // The load fallback (used when a shape query fails) must not bring deleted shapes back.
      const cachedShapes = this.lastCanvasShapesByBlueprintId.get(blueprintExternalId);
      if (cachedShapes) {
        const deleted = new Set(refsToDelete.map((ref) => ref.externalId));
        this.lastCanvasShapesByBlueprintId.set(
          blueprintExternalId,
          cachedShapes.filter((shape) => !deleted.has(shape.externalId))
        );
      }
    };
  }

  /**
   * Rules are upserted with replace:false, so removing a rule from the client leaves orphan
   * BlueprintRule nodes in DMS; load would still return them and shapes keep evaluating them.
   * Drop any rule instance under each retained group that is not in the current blueprint state.
   *
   * **Safety:** Never prune when `rg.rules` is empty or when the group is **global/shared**.
   * Empty client rules often mean failed load / import / 429 — pruning would delete real DMS rules.
   * Global definitions must only be removed via the library editor, not blueprint autosave.
   */
  private async syncRulesWithinGroupsBeforeSave(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<void> {
    const baselineGroupMap = this.lastSavedRuleIdsByBlueprintAndGroup.get(blueprintExternalId);
    const groupsToCheck: RuleGroup[] = [];
    const desiredRuleIdsByGroup = new Map<string, Set<string>>();

    const loadComplete = this.isRuleLoadComplete(blueprintExternalId);
    const unconfirmed = this.unconfirmedDeletesByBlueprintId.get(blueprintExternalId);
    for (const rg of blueprint.ruleGroups || []) {
      const rules = rg.rules || [];
      if (rg.isGlobal === true) {
        // A blueprint save never writes library groups: a rule dropped from one stays in DMS.
        for (const baselineId of baselineGroupMap?.get(rg.id) ?? []) {
          if (!rules.some((r) => r.id === baselineId)) unconfirmed?.ruleIds.add(baselineId);
        }
        continue;
      }
      if (rules.length === 0) {
        // Empty usually means a failed load, so it is pruned only when this tab has saved or
        // loaded rules for the group (a delete of its last rule) and the load was complete.
        if (!loadComplete || !(baselineGroupMap?.get(rg.id)?.size ?? 0)) continue;
      }
      desiredRuleIdsByGroup.set(rg.id, new Set(rules.map((r) => r.id)));

      const baselineRuleIds = baselineGroupMap?.get(rg.id);
      if (!baselineRuleIds) {
        // Group has no baseline -> must check DMS
        groupsToCheck.push(rg);
        continue;
      }
      const currentRuleIds = new Set(rules.map((r) => r.id));
      let lostRule = false;
      for (const baselineId of baselineRuleIds) {
        if (!currentRuleIds.has(baselineId)) {
          lostRule = true;
          break;
        }
      }
      if (lostRule) {
        groupsToCheck.push(rg);
      }
    }

    if (groupsToCheck.length === 0) {
      return;
    }

    const groupRefs = groupsToCheck.map((rg) => ({ space: BLUEPRINT_SPACE, externalId: rg.id }));
    const ruleGroupPath = this.blueprintRuleRuleGroupFilterPath();
    let ruleItems: CDFNode[] = [];
    const failedGroupIds = new Set<string>();
    try {
      ruleItems = await this.listAllRuleNodesForGroupRefsChunkedIn(groupRefs, ruleGroupPath);
    } catch (batchedError) {
      log.warn(
        "[BlueprintDMSService] syncRulesWithinGroupsBeforeSave: batched rule list failed; falling back to per-group list",
        batchedError
      );
      for (const rg of groupsToCheck) {
        try {
          const rulesRes = await withDmsLeafRetry("list rules for ruleGroup (sync)", () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_VIEW.space,
                    externalId: BLUEPRINT_RULE_VIEW.externalId,
                    version: BLUEPRINT_RULE_VIEW.version,
                  },
                },
              ],
              filter: {
                equals: {
                  property: ruleGroupPath,
                  value: { space: BLUEPRINT_SPACE, externalId: rg.id },
                },
              },
              limit: 1000,
            })
          );
          ruleItems.push(...assertCDFNodes(rulesRes.items || []));
        } catch (error) {
          failedGroupIds.add(rg.id);
          log.warn(
            `[BlueprintDMSService] syncRulesWithinGroupsBeforeSave: list rules failed for ${rg.id}`,
            error
          );
        }
      }
    }

    const unchecked = this.uncheckedRuleGroupIdsByBlueprint.get(blueprintExternalId) ?? new Set();
    for (const rg of groupsToCheck) {
      if (failedGroupIds.has(rg.id)) {
        unchecked.add(rg.id);
        for (const id of baselineGroupMap?.get(rg.id) ?? []) {
          if (!(rg.rules || []).some((r) => r.id === id)) unconfirmed?.ruleIds.add(id);
        }
      } else unchecked.delete(rg.id);
    }
    if (unchecked.size > 0)
      this.uncheckedRuleGroupIdsByBlueprint.set(blueprintExternalId, unchecked);
    else this.uncheckedRuleGroupIdsByBlueprint.delete(blueprintExternalId);

    const orphanNodes: CDFNode[] = [];
    for (const node of ruleItems) {
      const ext = (node as { externalId?: string }).externalId;
      if (!ext) continue;
      const r = extractInstanceProps<BlueprintRuleInstance>(node, BLUEPRINT_RULE_VIEW);
      const groupId = r.ruleGroup?.externalId;
      const desired = groupId ? desiredRuleIdsByGroup.get(groupId) : undefined;
      if (desired) {
        if (!desired.has(ext)) {
          orphanNodes.push(node);
        }
      } else {
        let wanted = false;
        for (const set of desiredRuleIdsByGroup.values()) {
          if (set.has(ext)) {
            wanted = true;
            break;
          }
        }
        if (!wanted) {
          orphanNodes.push(node);
        }
      }
    }

    if (orphanNodes.length > 0) {
      this.structuralWritesThisSave += orphanNodes.length;
      await this.deleteRulesSubtree(orphanNodes);
    }
  }

  private async syncRuleGraphBeforeSave(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<void> {
    this.unconfirmedDeletesByBlueprintId.set(blueprintExternalId, { ruleIds: new Set() });
    // Settle all three before failing, so no sync write is still running when the save rejects.
    const results = await Promise.allSettled([
      timed("save:sync-rule-bundles", () =>
        this.syncRuleBundlesBeforeSave(blueprintExternalId, blueprint)
      ),
      timed("save:sync-rule-groups", () =>
        this.syncRuleGroupsBeforeSave(blueprintExternalId, blueprint)
      ),
      timed("save:sync-rules-in-groups", () =>
        this.syncRulesWithinGroupsBeforeSave(blueprintExternalId, blueprint)
      ),
    ]);
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
    }
  }

  private async loadRuleGroupConfigs(
    blueprintExternalId: string
  ): Promise<Map<string, BlueprintRuleGroupConfigInstance>> {
    const byRuleGroup = new Map<string, BlueprintRuleGroupConfigInstance>();
    try {
      const res = await withDmsLeafRetry("list ruleGroup configs (load)", () =>
        this.client.instances.list({
          instanceType: "node",
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.space,
                externalId: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId,
                version: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version,
              },
            },
          ],
          filter: {
            equals: {
              property: blueprintRuleGroupConfigBlueprintFilterPath(),
              value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
            },
          },
          limit: 1000,
        })
      );
      for (const n of res.items || []) {
        const cfg = extractInstanceProps<BlueprintRuleGroupConfigInstance>(
          assertCDFNode(n),
          BLUEPRINT_RULE_GROUP_CONFIG_VIEW
        );
        const rgId = cfg.ruleGroup?.externalId;
        if (rgId) {
          byRuleGroup.set(rgId, cfg);
        }
      }
    } catch (error) {
      log.warn("[BlueprintDMSService] loadRuleGroupConfigs failed", error);
    }
    return byRuleGroup;
  }

  /** Batched `in` filter on edge endNode in shape.hasRuleGroup existence check. */
  private static readonly END_NODE_RULE_GROUP_IN_FILTER_BATCH = 200;
  private static readonly RULE_GROUP_REFS_IN_FILTER_CHUNK = 200;

  /**
   * List blueprint.hasRuleGroup edges and retrieve the referenced rule group nodes.
   */
  private async fetchBlueprintToRuleGroupPhase1(
    blueprintExternalId: string
  ): Promise<{ orderedGroupRefs: DirectRelation[]; groupNodes: CDFNode[] }> {
    const startNode = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
    let edgeItems: unknown[] = [];
    try {
      edgeItems = await listEdges(this.client, BLUEPRINT_HAS_RULE_GROUP_EDGE, startNode, {
        label: "list blueprint.hasRuleGroup edges (paged, load)",
      });
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] fetchBlueprintToRuleGroupPhase1: could not list blueprint.hasRuleGroup edges",
        error
      );
      this.ruleReadDegradedByBlueprintId.add(blueprintExternalId);
      return { orderedGroupRefs: [], groupNodes: [] };
    }
    if (edgeItems.length === 0) {
      return { orderedGroupRefs: [], groupNodes: [] };
    }
    const orderedGroupRefs: DirectRelation[] = [];
    const seen = new Set<string>();
    for (const e of edgeItems) {
      const end = (e as { endNode?: DirectRelation }).endNode;
      if (!end?.externalId) continue;
      const key = `${end.space}:${end.externalId}`;
      if (seen.has(key)) continue;
      seen.add(key);
      orderedGroupRefs.push({ space: end.space, externalId: end.externalId });
    }
    if (orderedGroupRefs.length === 0) {
      return { orderedGroupRefs: [], groupNodes: [] };
    }
    try {
      const rsResponse = await withDmsLeafRetry("retrieve rule groups (load list path)", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_GROUP_VIEW.space,
                externalId: BLUEPRINT_RULE_GROUP_VIEW.externalId,
                version: BLUEPRINT_RULE_GROUP_VIEW.version,
              },
            },
          ],
          items: orderedGroupRefs.map((ref) => ({
            instanceType: "node" as const,
            externalId: ref.externalId,
            space: ref.space,
          })),
        })
      );
      this.warnIfRetrieveMismatch(orderedGroupRefs, rsResponse.items, "loadRuleGroups rule groups");
      return { orderedGroupRefs, groupNodes: assertCDFNodes(rsResponse.items || []) };
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] fetchBlueprintToRuleGroupPhase1: retrieve rule groups failed",
        error
      );
      this.ruleReadDegradedByBlueprintId.add(blueprintExternalId);
      return { orderedGroupRefs: [], groupNodes: [] };
    }
  }

  /**
   * Batched `instances.list` where BlueprintRule.ruleGroup in (chunk of group refs).
   * Prefer this for normal loads (fewer requests).
   */
  private async listAllRuleNodesForGroupRefsChunkedIn(
    orderedGroupRefs: DirectRelation[],
    ruleGroupPath: string[]
  ): Promise<CDFNode[]> {
    const out: CDFNode[] = [];
    const n = orderedGroupRefs.length;
    for (let i = 0; i < n; i += BlueprintDMSService.RULE_GROUP_REFS_IN_FILTER_CHUNK) {
      const values = orderedGroupRefs
        .slice(i, i + BlueprintDMSService.RULE_GROUP_REFS_IN_FILTER_CHUNK)
        .map((r) => ({ space: r.space, externalId: r.externalId }));
      if (values.length === 0) break;
      let cursor: string | undefined;
      do {
        const ruleListResponse = await withDmsLeafRetry(
          "list rules for all ruleGroups (load)",
          () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_VIEW.space,
                    externalId: BLUEPRINT_RULE_VIEW.externalId,
                    version: BLUEPRINT_RULE_VIEW.version,
                  },
                },
              ],
              filter: {
                in: {
                  property: ruleGroupPath,
                  values,
                },
              },
              limit: 1000,
              cursor,
            })
        );
        out.push(...assertCDFNodes(ruleListResponse.items || []));
        cursor = ruleListResponse.nextCursor;
      } while (cursor);
    }
    return out;
  }

  /**
   * Load BlueprintRuleGroup graph (blueprint.hasRuleGroup + typed output/bindings) — reduced N+1.
   * @param opts.forceGroupRefs When set (e.g. after library import), load rules for these groups by
   * direct retrieve + rule query — avoids relying on blueprint→group edges visible yet (read-after-write).
   */
  private async loadRuleGroupsFromNewGraph(
    blueprintExternalId: string,
    opts?: { forceGroupRefs?: DirectRelation[] }
  ): Promise<RuleGroup[]> {
    return this.loadRuleGroupsFromNewGraphBatched(blueprintExternalId, opts);
  }

  private async loadRuleGroupsFromNewGraphBatched(
    blueprintExternalId: string,
    opts?: { forceGroupRefs?: DirectRelation[] }
  ): Promise<RuleGroup[]> {
    let orderedGroupRefs: DirectRelation[];
    let phase1Nodes: CDFNode[];

    if (opts?.forceGroupRefs && opts.forceGroupRefs.length > 0) {
      orderedGroupRefs = opts.forceGroupRefs.map((r) => ({
        space: r.space || BLUEPRINT_SPACE,
        externalId: r.externalId,
      }));
      try {
        const rsResponse = await withDmsLeafRetry("retrieve rule groups (forced refs)", () =>
          this.client.instances.retrieve({
            sources: [
              {
                source: {
                  type: "view",
                  space: BLUEPRINT_RULE_GROUP_VIEW.space,
                  externalId: BLUEPRINT_RULE_GROUP_VIEW.externalId,
                  version: BLUEPRINT_RULE_GROUP_VIEW.version,
                },
              },
            ],
            items: orderedGroupRefs.map((ref) => ({
              instanceType: "node" as const,
              externalId: ref.externalId,
              space: ref.space,
            })),
          })
        );
        phase1Nodes = assertCDFNodes(rsResponse.items || []);
        this.warnIfRetrieveMismatch(orderedGroupRefs, rsResponse.items, "forced refs import");
      } catch (error) {
        log.warn(
          "[BlueprintDMSService] loadRuleGroupsFromNewGraphBatched: forced retrieve failed",
          error
        );
        return [];
      }
    } else {
      const phase1 = await this.fetchBlueprintToRuleGroupPhase1(blueprintExternalId);
      orderedGroupRefs = phase1.orderedGroupRefs;
      phase1Nodes = phase1.groupNodes;
    }

    if (orderedGroupRefs.length === 0) {
      return [];
    }

    const isForcedImport = !!(opts?.forceGroupRefs && opts.forceGroupRefs.length > 0);
    const groupIds = orderedGroupRefs.map((r) => r.externalId);
    const [configs, { rulesByGroup, readOkByGroup }] = await Promise.all([
      this.loadRuleGroupConfigs(blueprintExternalId),
      readRules(this.client, groupIds, {
        onBindingRead: isForcedImport
          ? undefined
          : (bn, rid) => this.recordBindingRead(blueprintExternalId, bn, rid),
        onBindingsFailed: isForcedImport
          ? undefined
          : () => {
              this.reconcileUnsafeBlueprintIds.add(blueprintExternalId);
            },
      }),
    ]);

    const ruleGroups: RuleGroup[] = [];
    for (const ref of orderedGroupRefs) {
      const groupId = ref.externalId;
      const gNode = phase1Nodes.find((n) => (n as { externalId?: string }).externalId === groupId);
      if (!gNode && !isForcedImport) continue;
      const rg: Partial<BlueprintRuleGroupInstance> = gNode
        ? extractInstanceProps<BlueprintRuleGroupInstance>(gNode, BLUEPRINT_RULE_GROUP_VIEW)
        : {};
      const groupNameFallback = gNode ? "Rule" : groupId;
      const cfg = configs.get(groupId);
      const rules = rulesByGroup.get(groupId) ?? [];
      if (readOkByGroup.get(groupId) === true && rules.length === 0) {
        this.confirmedEmptyRuleGroupIds.add(groupId);
      }
      if (gNode) this.groupOwnership.remember(groupId, rg.isGlobal === true);
      ruleGroups.push({
        id: groupId,
        name: rg.name || groupNameFallback,
        rules,
        enabled: cfg?.enabled !== false,
        displayOrder: cfg?.displayOrder ?? undefined,
        isGlobal: gNode ? rg.isGlobal === true : true,
        tags: rg.tags,
      });
    }
    ruleGroups.sort(byDisplayOrderThenId);
    return ruleGroups;
  }

  private async loadRuleBundles(blueprintExternalId: string): Promise<RuleBundle[]> {
    const startNode = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
    const recordMemberEdge = (e: unknown) => {
      const edge = e as {
        space?: string;
        externalId?: string;
        startNode?: DirectRelation;
        endNode?: DirectRelation;
      };
      if (!edge.externalId || !edge.startNode || !edge.endNode) return;
      this.recordLoadRead(blueprintExternalId, {
        instanceType: "edge",
        space: edge.space ?? BLUEPRINT_SPACE,
        externalId: edge.externalId,
        type: BUNDLE_HAS_RULE_GROUP_EDGE,
        startNode: { space: edge.startNode.space, externalId: edge.startNode.externalId },
        endNode: { space: edge.endNode.space, externalId: edge.endNode.externalId },
      });
    };

    const edgeItems = await listEdges(this.client, BLUEPRINT_HAS_RULE_BUNDLE_EDGE, startNode, {
      label: "list blueprint.hasRuleBundle edges (paged, load)",
    });
    const orderedBundleRefs: DirectRelation[] = [];
    const seenEdge = new Set<string>();
    for (const e of edgeItems) {
      const end = (e as { endNode?: DirectRelation }).endNode;
      if (!end?.externalId) continue;
      const key = `${end.space}:${end.externalId}`;
      if (seenEdge.has(key)) continue;
      seenEdge.add(key);
      orderedBundleRefs.push({ space: end.space, externalId: end.externalId });
    }

    if (orderedBundleRefs.length === 0) {
      return [];
    }

    let bundleNodes: CDFNode[] = [];
    try {
      const retrieve = await withDmsLeafRetry("loadRuleBundles: retrieve bundle nodes", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_BUNDLE_VIEW.space,
                externalId: BLUEPRINT_RULE_BUNDLE_VIEW.externalId,
                version: BLUEPRINT_RULE_BUNDLE_VIEW.version,
              },
            },
          ],
          items: orderedBundleRefs.map((r) => ({
            externalId: r.externalId,
            space: r.space || BLUEPRINT_SPACE,
            instanceType: "node" as const,
          })),
        })
      );
      bundleNodes = assertCDFNodes(retrieve.items || []);
    } catch (error) {
      log.warn("[BlueprintDMSService] loadRuleBundles: retrieve bundles failed", error);
      this.ruleReadDegradedByBlueprintId.add(blueprintExternalId);
      return [];
    }

    const cfgByBundleId = new Map<string, BlueprintRuleBundleConfigInstance>();
    try {
      const cfgRes = await withDmsLeafRetry("list bundle configs (load)", () =>
        this.client.instances.list({
          instanceType: "node",
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.space,
                externalId: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId,
                version: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version,
              },
            },
          ],
          filter: {
            equals: {
              property: blueprintRuleBundleConfigBlueprintFilterPath(),
              value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
            },
          },
          limit: 1000,
        })
      );
      for (const n of cfgRes.items || []) {
        const cfg = extractInstanceProps<BlueprintRuleBundleConfigInstance>(
          assertCDFNode(n),
          BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW
        );
        const bid = cfg.ruleBundle?.externalId;
        if (bid) {
          cfgByBundleId.set(bid, cfg);
        }
      }
    } catch {
      /* optional */
    }

    const groupEdgesByBundle = new Map<string, string[]>();
    try {
      const grEdges = await listEdges(
        this.client,
        BUNDLE_HAS_RULE_GROUP_EDGE,
        {
          in: orderedBundleRefs.map((r) => ({
            space: r.space || BLUEPRINT_SPACE,
            externalId: r.externalId,
          })),
        },
        { label: "list bundle.hasRuleGroup edges (batched, load)" }
      );
      for (const ed of grEdges) {
        const bid = ed.startNode?.externalId;
        const gid = ed.endNode?.externalId;
        if (!bid || !gid) continue;
        recordMemberEdge(ed);
        const list = groupEdgesByBundle.get(bid);
        if (list) {
          if (!list.includes(gid)) list.push(gid);
        } else {
          groupEdgesByBundle.set(bid, [gid]);
        }
      }
    } catch {
      // Members may be missing: a save must not take that as removals.
      this.reconcileUnsafeBlueprintIds.add(blueprintExternalId);
    }

    const ruleBundles: RuleBundle[] = [];
    let fallbackOrder = 0;
    for (const ref of orderedBundleRefs) {
      const bundleId = ref.externalId;
      const node = bundleNodes.find((n) => (n as { externalId?: string }).externalId === bundleId);
      if (!node) continue;
      const bi = extractInstanceProps<BlueprintRuleBundleInstance>(
        node,
        BLUEPRINT_RULE_BUNDLE_VIEW
      );
      const cfg = cfgByBundleId.get(bundleId);
      const groupIds = groupEdgesByBundle.get(bundleId) ?? [];

      this.bundleOwnership.remember(bundleId, bi.isGlobal === true);
      ruleBundles.push({
        id: bundleId,
        name: bi.name || "Bundle",
        description: typeof bi.description === "string" ? bi.description : undefined,
        ruleGroupIds: groupIds,
        bulkApply: bi.bulkApply !== false, // default true
        enabled: cfg?.enabled !== false,
        displayOrder: cfg?.displayOrder ?? fallbackOrder,
        isGlobal: bi.isGlobal === true,
        ...(Array.isArray(bi.tags) ? { tags: bi.tags } : {}),
      });
      fallbackOrder += 1;
    }

    ruleBundles.sort(byDisplayOrderThenId);
    return ruleBundles;
  }

  private async loadRuleGroups(blueprintExternalId: string): Promise<RuleGroup[]> {
    return this.loadRuleGroupsFromNewGraph(blueprintExternalId);
  }

  /**
   * Resolve shape → rule group assignments from shape.hasRuleGroup edges.
   */
  private async loadShapeRuleGroupAssignments(
    blueprintProps: DigitalBlueprintInstance,
    shapes: CanvasShapeInstance[],
    ruleGroupIds: string[]
  ): Promise<Record<string, string[]>> {
    const dmsToOrnate = new Map<string, string>();
    for (const s of shapes) {
      dmsToOrnate.set(s.externalId, this.getOrnateShapeIdFromCanvasShape(s));
    }
    if (shapes.length === 0) {
      return {};
    }

    const shapeRefs = shapes.map((s) => ({
      space: s.space,
      externalId: s.externalId,
    }));

    const acc: Record<string, string[]> = {};
    const recordEdge = (e: unknown) => {
      const edge = e as {
        space?: string;
        externalId?: string;
        startNode?: DirectRelation;
        endNode?: DirectRelation;
      };
      if (!edge.externalId || !edge.startNode || !edge.endNode) return;
      this.recordLoadRead(blueprintProps.externalId, {
        instanceType: "edge",
        space: edge.space ?? BLUEPRINT_SPACE,
        externalId: edge.externalId,
        type: SHAPE_HAS_RULE_GROUP_EDGE,
        startNode: { space: edge.startNode.space, externalId: edge.startNode.externalId },
        endNode: { space: edge.endNode.space, externalId: edge.endNode.externalId },
      });
    };
    const pushEdge = (e: unknown) => {
      const edge = e as {
        startNode?: DirectRelation;
        endNode?: DirectRelation;
      };
      const start = edge.startNode;
      const end = edge.endNode;
      if (!start?.externalId || !end?.externalId) return;
      const ornateId = dmsToOrnate.get(start.externalId);
      if (!ornateId) return;
      recordEdge(e);
      if (!acc[ornateId]) acc[ornateId] = [];
      if (!acc[ornateId].includes(end.externalId)) {
        acc[ornateId].push(end.externalId);
      }
    };

    const anyShapeRuleGroupEdgeExists = async (): Promise<boolean> => {
      if (ruleGroupIds.length === 0) return false;
      const BATCH = BlueprintDMSService.END_NODE_RULE_GROUP_IN_FILTER_BATCH;
      try {
        for (let i = 0; i < ruleGroupIds.length; i += BATCH) {
          const endNodeValues = ruleGroupIds
            .slice(i, i + BATCH)
            .map((id) => ({ space: BLUEPRINT_SPACE, externalId: id }));
          const res = await withDmsLeafRetry("list shape.hasRuleGroup edges (exists)", () =>
            this.client.instances.list({
              instanceType: "edge",
              filter: {
                and: [
                  { equals: { property: ["edge", "type"], value: SHAPE_HAS_RULE_GROUP_EDGE } },
                  { in: { property: ["edge", "endNode"], values: endNodeValues } },
                ],
              },
              limit: 1,
            })
          );
          if ((res.items?.length ?? 0) > 0) return true;
        }
        return false;
      } catch (e) {
        log.warn(
          "[BlueprintDMSService] loadShapeRuleGroupAssignments: edge existence check failed, loading all",
          e
        );
        return true;
      }
    };

    const SHAPE_RULE_GROUP_EDGE_START_BATCH = 200;
    const SHAPE_RULE_GROUP_EDGE_LOAD_CONCURRENCY = 3;
    const batches: { space: string; externalId: string }[][] = [];
    for (let i = 0; i < shapeRefs.length; i += SHAPE_RULE_GROUP_EDGE_START_BATCH) {
      batches.push(shapeRefs.slice(i, i + SHAPE_RULE_GROUP_EDGE_START_BATCH));
    }

    try {
      if (batches.length > 1 && !(await anyShapeRuleGroupEdgeExists())) {
        return {};
      }
      await runWithPool(batches, SHAPE_RULE_GROUP_EDGE_LOAD_CONCURRENCY, async (batch) => {
        const edges = await listEdges(
          this.client,
          SHAPE_HAS_RULE_GROUP_EDGE,
          { in: batch },
          { label: "list shape.hasRuleGroup edges (batched)" }
        );
        for (const e of edges) {
          pushEdge(e);
        }
      });
    } catch (error) {
      log.warn("[BlueprintDMSService] loadShapeRuleGroupAssignments failed", error);
      // The assignments DMS holds were not read: a save must not take their absence as removals.
      this.reconcileUnsafeBlueprintIds.add(blueprintProps.externalId);
      return {};
    }

    // D7: Diagram-linked annotation rects inherit rule groups from their FILE_URL parent at load
    // (`inheritDiagramAnnotationShapeRuleGroups` in nodesToBlueprintDefinition). We no longer persist
    // per-rect shape.hasRuleGroup edges for those shapes, so the former endNode supplement (expensive
    // full-graph scan by rule group) was removed.

    return acc;
  }

  /**
   * Load SmartTag nodes from direct relation list
   */
  private async loadSmartTags(refs: DirectRelation[]): Promise<SmartTagInstance[]> {
    if (!refs || refs.length === 0) return [];

    log.debug(`Blueprint DMS: Loading ${refs.length} smart tags`);

    // Batch retrieve in chunks to avoid API limits
    const RETRIEVE_BATCH_SIZE = 1000;
    const allTags: SmartTagInstance[] = [];

    for (let i = 0; i < refs.length; i += RETRIEVE_BATCH_SIZE) {
      const batch = refs.slice(i, i + RETRIEVE_BATCH_SIZE);

      const response = await withDmsLeafRetry("retrieve smart tags batch (load)", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: SMART_TAG_VIEW.space,
                externalId: SMART_TAG_VIEW.externalId,
                version: SMART_TAG_VIEW.version,
              },
            },
          ],
          items: batch.map((ref) => ({
            externalId: ref.externalId,
            space: ref.space,
            instanceType: "node" as const,
          })),
        })
      );

      this.warnIfRetrieveMismatch(batch, response.items, "loadSmartTags");
      const tags = (response.items || [])
        .map((node) => extractInstanceProps<SmartTagInstance>(assertCDFNode(node), SMART_TAG_VIEW))
        .filter((t) => {
          const ok =
            Boolean(t.externalId) &&
            typeof t.positionX === "number" &&
            !Number.isNaN(t.positionX) &&
            typeof t.positionY === "number" &&
            !Number.isNaN(t.positionY);
          if (!ok) {
            log.warn("[BlueprintDMSService] Dropping malformed SmartTag instance", t);
          }
          return ok;
        });

      allTags.push(...tags);
    }

    log.debug(`Blueprint DMS: Successfully loaded ${allTags.length} smart tags`);
    return allTags;
  }

  /**
   * Load BackgroundFile nodes from direct relation list
   */
  private async loadBackgroundFiles(refs: DirectRelation[]): Promise<BackgroundFileInstance[]> {
    if (!refs || refs.length === 0) return [];

    log.debug(`Blueprint DMS: Loading ${refs.length} background files`);

    // Batch retrieve in chunks to avoid API limits
    const RETRIEVE_BATCH_SIZE = 1000;
    const allFiles: BackgroundFileInstance[] = [];

    for (let i = 0; i < refs.length; i += RETRIEVE_BATCH_SIZE) {
      const batch = refs.slice(i, i + RETRIEVE_BATCH_SIZE);

      const response = await withDmsLeafRetry("retrieve background files batch (load)", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: BACKGROUND_FILE_VIEW.space,
                externalId: BACKGROUND_FILE_VIEW.externalId,
                version: BACKGROUND_FILE_VIEW.version,
              },
            },
          ],
          items: batch.map((ref) => ({
            externalId: ref.externalId,
            space: ref.space,
            instanceType: "node" as const,
          })),
        })
      );

      this.warnIfRetrieveMismatch(batch, response.items, "loadBackgroundFiles");
      const files = (response.items || []).map((node) =>
        extractInstanceProps<BackgroundFileInstance>(assertCDFNode(node), BACKGROUND_FILE_VIEW)
      );

      allFiles.push(...files);
    }

    log.debug(`Blueprint DMS: Successfully loaded ${allFiles.length} background files`);
    return allFiles;
  }

  /**
   * DMS / view mapping may leave x,y only inside shapeConfig.attrs (especially FILE_URL).
   * Do not treat missing top-level coordinates as "malformed" — that drops file cards on reload.
   */
  private isCanvasShapeInstanceLoadable(s: CanvasShapeInstance): boolean {
    if (!s?.externalId) return false;
    const attrs = s.shapeConfig?.attrs;
    const attrObj =
      attrs && typeof attrs === "object" ? (attrs as Record<string, unknown>) : undefined;
    const typeStr =
      (typeof s.shapeType === "string" && s.shapeType) ||
      (attrObj && typeof attrObj.type === "string" && String(attrObj.type)) ||
      (typeof s.className === "string" && s.className);
    if (!typeStr) return false;
    if (typeof s.x === "number" && Number.isNaN(s.x)) return false;
    if (typeof s.y === "number" && Number.isNaN(s.y)) return false;
    return true;
  }

  /**
   * Paginated listing of CanvasShape refs by `blueprint` direct relation (indexed).
   */
  private async listCanvasShapeRefsByBlueprintRelation(
    blueprintExternalId: string
  ): Promise<DirectRelation[]> {
    const blueprintRef = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
    const filter = {
      equals: {
        property: canvasShapeViewPropertyPath("blueprint"),
        value: blueprintRef,
      },
    };

    try {
      const items = await listAll(this.client, CANVAS_SHAPE_VIEW, filter, {
        label: "list CanvasShape refs by blueprint",
      });
      return items
        .filter((n) => n?.space && n?.externalId)
        .map((n) => ({ space: n.space, externalId: n.externalId }));
    } catch (error: unknown) {
      log.warn("[BlueprintDMSService] listCanvasShapeRefsByBlueprintRelation failed:", error);
      return [];
    }
  }

  /**
   * Load all canvas shapes for a blueprint via `blueprint` back-reference (no 2000 list cap).
   */
  private async loadCanvasShapesByBlueprintQuery(
    blueprintExternalId: string
  ): Promise<CanvasShapeInstance[]> {
    const all: CanvasShapeInstance[] = [];
    try {
      let cursor: string | undefined;
      const blueprintRef = { space: BLUEPRINT_SPACE, externalId: blueprintExternalId };
      do {
        const res = await withDmsLeafRetry("list CanvasShape by blueprint (page)", () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: CANVAS_SHAPE_VIEW.space,
                  externalId: CANVAS_SHAPE_VIEW.externalId,
                  version: CANVAS_SHAPE_VIEW.version,
                },
              },
            ],
            filter: {
              equals: {
                property: canvasShapeViewPropertyPath("blueprint"),
                value: blueprintRef,
              },
            },
            limit: 1000,
            cursor,
          })
        );
        cursor = res.nextCursor;
        for (const node of res.items || []) {
          const shapeInstance = extractInstanceProps<CanvasShapeInstance>(
            assertCDFNode(node),
            CANVAS_SHAPE_VIEW
          );
          if (!this.isCanvasShapeInstanceLoadable(shapeInstance)) {
            log.warn(
              "[BlueprintDMSService] Dropping unusable CanvasShape from blueprint list query",
              shapeInstance
            );
            continue;
          }
          all.push(shapeInstance);
        }
        if (cursor) {
          await sleep(25);
        }
      } while (cursor);
    } catch (error: unknown) {
      log.warn("[BlueprintDMSService] loadCanvasShapesByBlueprintQuery failed:", error);
      return this.lastCanvasShapesByBlueprintId.get(blueprintExternalId) ?? [];
    }
    log.debug(
      `Blueprint DMS: Loaded ${all.length} canvas shapes via blueprint query (no list expansion)`
    );
    return this.hydrateShapeConfigs(all);
  }

  private async loadCanvasShapesForBlueprint(
    blueprintExternalId: string,
    legacyShapeRefs: DirectRelation[]
  ): Promise<CanvasShapeInstance[]> {
    this.unloadableTopLevelShapesByBlueprint.delete(blueprintExternalId);
    const queried = await this.loadCanvasShapesByBlueprintQuery(blueprintExternalId);

    if (queried.length > 0) {
      this.lastCanvasShapesByBlueprintId.set(blueprintExternalId, queried);
      return queried;
    }

    // Lookup succeeded and found nothing, and the blueprint lists no shapes: the canvas is
    // empty (e.g. everything was deleted). Shapes seen earlier in the session must not come back.
    // (A failed blueprint query already returns the cached shapes itself.)
    if (legacyShapeRefs.length === 0) {
      this.lastCanvasShapesByBlueprintId.set(blueprintExternalId, []);
      return [];
    }
    return this.lastCanvasShapesByBlueprintId.get(blueprintExternalId) ?? [];
  }

  /**
   * Hydrate shapeConfig from CDF Files when stored externally.
   */
  private async hydrateShapeConfigs(shapes: CanvasShapeInstance[]): Promise<CanvasShapeInstance[]> {
    const shapesWithFiles = shapes.filter((shape) => shapeConfigFileRefOf(shape.shapeConfig));
    if (shapesWithFiles.length === 0) {
      for (const shape of shapes) this.unloadableShapeExternalIds.delete(shape.externalId);
      return shapes;
    }

    const fileIds = [
      ...new Set(
        shapesWithFiles.map(
          (shape) => shapeConfigFileRefOf(shape.shapeConfig)?.configFileExternalId as string
        )
      ),
    ];
    const urlByFileId = await this.shapeConfigDownloadUrls(fileIds);

    const hydrated = new Map<string, Record<string, unknown>>();
    const SHAPE_CONFIG_DOWNLOAD_CONCURRENCY = 3;
    await runWithPool(shapesWithFiles, SHAPE_CONFIG_DOWNLOAD_CONCURRENCY, async (shape) => {
      const ref = shapeConfigFileRefOf(shape.shapeConfig) as ShapeConfigFileRef;
      const downloadUrl = urlByFileId.get(ref.configFileExternalId);
      if (!downloadUrl) {
        log.warn(
          `[BlueprintDMSService] Shape config file ${ref.configFileExternalId} of ${shape.externalId} is missing; the shape is left as stored`
        );
        return;
      }
      try {
        const fileContentResponse = await withDmsRetry("GET shape config file", () =>
          this.client.get(downloadUrl)
        );
        const text = await decodeFileContent(fileContentResponse.data);
        if (!text) return;
        const config = JSON.parse(text) as Record<string, unknown>;
        hydrated.set(shape.externalId, config);
        this.loadedShapeConfigRefs.set(shape.externalId, {
          ref: { ...ref },
          hash: await sha256HexPrefix(canonicalJson(config), 32),
        });
      } catch (error) {
        log.warn(
          `[BlueprintDMSService] Failed to load/parse shape config file for ${shape.externalId}:`,
          error
        );
      }
    });

    // A shape whose file could not be read (and anything nested in it) stays out of the canvas
    // and its stored node is left alone; every other shape loads.
    const unloadable = new Set(
      shapesWithFiles.filter((s) => !hydrated.has(s.externalId)).map((s) => s.externalId)
    );
    for (let grew = unloadable.size > 0; grew; ) {
      grew = false;
      for (const shape of shapes) {
        if (
          !unloadable.has(shape.externalId) &&
          shape.parentShapeId &&
          unloadable.has(shape.parentShapeId)
        ) {
          unloadable.add(shape.externalId);
          grew = true;
        }
      }
    }
    const result: CanvasShapeInstance[] = [];
    for (const shape of shapes) {
      if (unloadable.has(shape.externalId)) {
        this.unloadableShapeExternalIds.add(shape.externalId);
        const bp = shape.blueprint?.externalId;
        if (bp && !shape.parentShapeId) {
          const ids = this.unloadableTopLevelShapesByBlueprint.get(bp) ?? new Set<string>();
          ids.add(shape.externalId);
          this.unloadableTopLevelShapesByBlueprint.set(bp, ids);
        }
        continue;
      }
      this.unloadableShapeExternalIds.delete(shape.externalId);
      const replacement = hydrated.get(shape.externalId);
      result.push(replacement ? { ...shape, shapeConfig: replacement } : shape);
    }
    return result;
  }

  /**
   * Download URLs by file external id. Ids CDF does not know are dropped and the rest asked again;
   * if the batch still fails, each file is asked for on its own so one bad file stays one shape.
   */
  private async shapeConfigDownloadUrls(fileIds: string[]): Promise<Map<string, string>> {
    const urls = new Map<string, string>();
    const collect = (items: unknown[] | undefined) => {
      for (const item of items ?? []) {
        const { externalId, downloadUrl } = item as { externalId?: string; downloadUrl?: string };
        if (externalId && downloadUrl) urls.set(externalId, downloadUrl);
      }
    };
    let remaining = fileIds;
    for (let attempt = 0; remaining.length > 0 && attempt < 2; attempt += 1) {
      try {
        collect(
          await this.client.files.getDownloadUrls(remaining.map((externalId) => ({ externalId })))
        );
        return urls;
      } catch (error) {
        const missing = new Set(missingFileExternalIds(error));
        if (missing.size === 0) break;
        remaining = remaining.filter((id) => !missing.has(id));
      }
    }
    if (remaining.length === 0) return urls;
    await runWithPool(remaining, 3, async (externalId) => {
      try {
        collect(await this.client.files.getDownloadUrls([{ externalId }]));
      } catch (error) {
        log.warn(
          `[BlueprintDMSService] No download URL for shape config file ${externalId}`,
          error
        );
      }
    });
    return urls;
  }

  /**
   * Load AccessRight nodes from direct relation list
   */
  private async loadAccessRights(
    refs: DirectRelation[],
    blueprintId?: string
  ): Promise<Array<AccessRightInstance & { userData?: CDFUserInstance }>> {
    if (blueprintId) this.accessReadDegradedBlueprintIds.delete(blueprintId);
    if (!refs || refs.length === 0) return [];

    const response = await withDmsLeafRetry("retrieve access rights (load)", () =>
      this.client.instances.retrieve({
        sources: [
          {
            source: {
              type: "view",
              space: ACCESS_RIGHT_VIEW.space,
              externalId: ACCESS_RIGHT_VIEW.externalId,
              version: ACCESS_RIGHT_VIEW.version,
            },
          },
        ],
        items: refs.map((ref) => ({
          externalId: ref.externalId,
          space: ref.space,
          instanceType: "node" as const,
        })),
      })
    );

    const accessRights = (response.items || []).map((node) =>
      extractInstanceProps<AccessRightInstance>(assertCDFNode(node), ACCESS_RIGHT_VIEW)
    );

    // Fetch user details
    const userRefs = accessRights
      .map((ar) => ar.user?.externalId)
      .filter((id): id is string => !!id);

    let users: CDFUserInstance[] = [];
    try {
      users = await this.fetchUsersOrThrow(userRefs);
    } catch (error) {
      // Saves then leave the access rights as DMS has them (see `blueprintDefinitionToNodes`).
      log.warn("[BlueprintDMSService] Error fetching users:", error);
      if (blueprintId) this.accessReadDegradedBlueprintIds.add(blueprintId);
    }
    const userMap = new Map(users.map((u) => [u.externalId, u]));

    return accessRights.map((ar) => {
      const userData = ar.user?.externalId ? userMap.get(ar.user.externalId) : undefined;
      return {
        ...ar,
        userData,
      };
    });
  }

  /**
   * Fetch BlueprintUser nodes by external IDs
   */
  private async fetchUsers(externalIds: string[]): Promise<CDFUserInstance[]> {
    try {
      return await this.fetchUsersOrThrow(externalIds);
    } catch (error) {
      log.warn("[BlueprintDMSService] Error fetching users:", error);
      return [];
    }
  }

  private async fetchUsersOrThrow(externalIds: string[]): Promise<CDFUserInstance[]> {
    if (externalIds.length === 0) return [];
    const response = await withDmsLeafRetry("retrieve user nodes (load)", () =>
      this.client.instances.retrieve({
        sources: [
          {
            source: {
              type: "view",
              space: BLUEPRINT_USER_VIEW.space,
              externalId: BLUEPRINT_USER_VIEW.externalId,
              version: BLUEPRINT_USER_VIEW.version,
            },
          },
        ],
        items: externalIds.map((id) => ({
          externalId: id,
          space: BLUEPRINT_SPACE,
          instanceType: "node" as const,
        })),
      })
    );

    return (response.items || []).map((node) =>
      extractInstanceProps<CDFUserInstance>(assertCDFNode(node), BLUEPRINT_USER_VIEW)
    );
  }

  /**
   * Fetch a single BlueprintUser node
   */
  private async fetchUser(externalId: string): Promise<CDFUserInstance | undefined> {
    const users = await this.fetchUsers([externalId]);
    return users[0];
  }

  /**
   * Ornate / client shape id for Inspector keys (shapeAttributes, shapeRuleGroups).
   */
  private getOrnateShapeIdFromCanvasShape(shape: CanvasShapeInstance): string {
    const id = shape.shapeConfig?.id;
    if (typeof id === "string" && id.length > 0) {
      return id;
    }
    return shape.externalId;
  }

  /**
   * Check if a shape should be flattened (GROUP with children exceeding size threshold)
   */
  private shouldFlattenShape(shape: OrnateExportShape, blueprint: BlueprintDefinition): boolean {
    if (shape.attrs?.type !== "GROUP" || !shape.children?.length) {
      return false;
    }
    // A rule edge starts at the child's CanvasShape node, not its wrapper.
    if (
      shape.children.some(
        (child) => blueprint.shapeRuleGroups?.[String(child.attrs?.id ?? child.id)]?.length
      )
    )
      return true;
    const serialized = JSON.stringify(shape);
    const SIZE_THRESHOLD = 35 * 1024; // 35KB threshold (leave buffer for 40KB limit)
    return serialized.length > SIZE_THRESHOLD;
  }

  /**
   * Extract minimal shapeConfig, removing properties already stored in dedicated columns.
   * If still too large, store full config in CDF Files and keep a reference.
   */
  private async extractMinimalShapeConfig(
    shape: OrnateExportShape,
    childrenToStore: OrnateExportShape[],
    blueprintExternalId: string,
    shapeExternalId: string,
    build: { files: ShapeConfigFile[]; prime: boolean }
  ): Promise<OrnateExportShape | ShapeConfigFileRef> {
    // Create a copy of the shape
    const config = { ...shape };

    // Ensure id is at root level for load-time lookup (Konva uses attrs.id)
    if (!config.id && config.attrs?.id != null) {
      const aid = config.attrs.id;
      config.id = typeof aid === "string" ? aid : String(aid);
    }

    // Remove properties that are already stored in dedicated columns
    if (config.attrs) {
      const {
        type: _type,
        x: _x,
        y: _y,
        width: _width,
        height: _height,
        rotation: _rotation,
        scaleX: _scaleX,
        scaleY: _scaleY,
        fill: _fill,
        stroke: _stroke,
        strokeWidth: _strokeWidth,
        text: _text,
        containerId: _containerId,
        coreAssetExternalId: _coreAssetExternalId,
        coreTimeseriesExternalId: _coreTimeseriesExternalId,
        name: _name,
        ...attrs
      } = { ...config.attrs };

      // Only keep attrs if there are remaining properties
      if (Object.keys(attrs).length > 0) {
        config.attrs = attrs;
      } else {
        config.attrs = undefined;
      }
    }

    // Add children back (either empty or non-flattened)
    config.children = childrenToStore;

    // Check size and warn if still large
    const configSize = JSON.stringify(config).length;
    const SOFT_LIMIT = 38 * 1024; // 38KB warning threshold
    const HARD_LIMIT = 40 * 1024; // 40KB CDF JSON property limit
    if (configSize > SOFT_LIMIT) {
      log.warn(
        `[BlueprintDMSService] Shape ${shape.attrs?.id || shape.id} shapeConfig is ${Math.round(configSize / 1024)}KB, close to 40KB limit`
      );
    }

    if (configSize >= HARD_LIMIT) {
      // Only a reference is built here; `save` uploads the file if this shape is written.
      const hash = await sha256HexPrefix(canonicalJson(config), 32);
      const loaded = this.loadedShapeConfigRefs.get(shapeExternalId);
      if (loaded && (build.prime || loaded.hash === hash)) {
        return { ...loaded.ref };
      }
      const preferred = `${SHAPE_CONFIG_FILE_PREFIX}${shapeExternalId}_${hash.slice(0, 16)}`;
      const externalId = await clampBlueprintNodeExternalId(
        preferred,
        `${shapeExternalId}\0shapeconfig\0${hash}`
      );
      build.files.push({
        externalId,
        content: JSON.stringify(config),
        blueprintExternalId,
        shapeExternalId,
      });
      return { configFileExternalId: externalId, configFileSize: configSize, configFileHash: hash };
    }

    return config;
  }

  /** Uploads an oversized shape config. Its id is content-addressed, so overwriting is harmless. */
  private async uploadShapeConfigFile(file: ShapeConfigFile): Promise<void> {
    await withDmsRetry("upload shape config file", () =>
      this.client.files.upload(
        {
          name: `${file.externalId}.json`,
          externalId: file.externalId,
          mimeType: "application/json",
          metadata: {
            type: "shapeConfig",
            blueprintExternalId: file.blueprintExternalId,
            shapeExternalId: file.shapeExternalId,
          },
        },
        file.content,
        true
      )
    );
  }

  /** Deletes shape config files; ids CDF does not know are dropped and the rest retried once. */
  private async deleteShapeConfigFiles(externalIds: string[]): Promise<void> {
    let remaining = [...new Set(externalIds)].filter((id) =>
      id.startsWith(SHAPE_CONFIG_FILE_PREFIX)
    );
    for (let attempt = 0; remaining.length > 0 && attempt < 2; attempt += 1) {
      try {
        await this.client.files.delete(remaining.map((externalId) => ({ externalId })));
        return;
      } catch (error) {
        const missing = new Set(missingFileExternalIds(error));
        if (missing.size === 0) throw error;
        remaining = remaining.filter((id) => !missing.has(id));
      }
    }
  }

  /**
   * Recursively flatten a shape and its children into separate CanvasShape nodes
   */
  private async flattenShape(
    blueprint: BlueprintDefinition,
    shape: OrnateExportShape,
    blueprintExternalId: string,
    parentShapeId: string | null,
    index: number,
    nodes: InstancesUpsertItem[],
    shapeRefs: DirectRelation[],
    defaultStyles: Record<string, unknown>,
    build: { files: ShapeConfigFile[]; prime: boolean }
  ): Promise<void> {
    const ornateShapeId = String(shape.attrs?.id ?? shape.id ?? index);

    if (isEphemeralOrnateExportShape(shape as OrnateShapeObject)) {
      return;
    }

    const shapeExternalId = await buildCanvasShapeDmsExternalId(blueprintExternalId, ornateShapeId);
    this.ornateIdByShapeExternalId.set(shapeExternalId, ornateShapeId);

    // Its config file could not be read on load: what the canvas has is not the shape, so its
    // stored node is left as it is (it stays listed on the blueprint).
    if (this.unloadableShapeExternalIds.has(shapeExternalId)) {
      if (!parentShapeId) shapeRefs.push({ space: BLUEPRINT_SPACE, externalId: shapeExternalId });
      return;
    }

    // Only add to shapeRefs if top-level (no parent)
    if (!parentShapeId) {
      shapeRefs.push({ space: BLUEPRINT_SPACE, externalId: shapeExternalId });
    }

    const needsFlatten = this.shouldFlattenShape(shape, blueprint);
    const childrenToStore = needsFlatten ? [] : shape.children || [];
    const childrenToFlatten = needsFlatten ? shape.children || [] : [];

    // Extract minimal shapeConfig (without duplicating dedicated column data)
    const minimalConfig = await this.extractMinimalShapeConfig(
      shape,
      childrenToStore,
      blueprintExternalId,
      shapeExternalId,
      build
    );

    const attributeRefs: DirectRelation[] = [];
    const tier1 = tier1ColumnsFromAttrs(shape.attrs);

    /* v8 ignore start — Ornate export attrs are partial; defaults are defensive at persistence boundary */
    const shapeProperties: Record<string, unknown> = {
      shapeType: shape.attrs?.type || "RECT",
      className: shape.className || "Rect",
      x: shape.attrs?.x || 0,
      y: shape.attrs?.y || 0,
      width: shape.attrs?.width,
      height: shape.attrs?.height,
      rotation: shape.attrs?.rotation || 0,
      scaleX: shape.attrs?.scaleX || 1.0,
      scaleY: shape.attrs?.scaleY || 1.0,
      fill: shape.attrs?.fill,
      stroke: shape.attrs?.stroke,
      strokeWidth: shape.attrs?.strokeWidth,
      text: shape.attrs?.text,
      zIndex: index,
      containerId: shape.attrs?.containerId,
      // For FILE_URL shapes, extract only space and externalId (DMS direct relation format)
      fileReference: (() => {
        const fr = shape.attrs?.fileReference;
        if (fr && typeof fr === "object" && fr !== null && "space" in fr && "externalId" in fr) {
          const o = fr as Record<string, unknown>;
          if (typeof o.space === "string" && typeof o.externalId === "string") {
            return { space: o.space, externalId: o.externalId };
          }
        }
        return undefined;
      })(),
      defaultFill: defaultStyles.fill,
      defaultStroke: defaultStyles.stroke,
      defaultText: defaultStyles.text,
      parentShapeId: parentShapeId,
      blueprint: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
      // For FILE_URL shapes, store the current page number; for other shapes, store the page number attribute
      pageNumber:
        shape.attrs?.type === "FILE_URL" ? shape.attrs?.PDFCurrentPage : shape.attrs?.pageNumber,
      coreAssetExternalId: tier1.coreAssetExternalId ?? null,
      coreTimeseriesExternalId: tier1.coreTimeseriesExternalId ?? null,
      attrsName: tier1.attrsName ?? null,
      shapeConfig: minimalConfig,
    };
    /* v8 ignore end */
    // Clear list when empty (merge upsert would otherwise keep stale relations)
    shapeProperties.attributes = attributeRefs.length > 0 ? attributeRefs : null;

    // Shape node first so CanvasShapeAttribute.canvasShape can resolve in the same batch
    nodes.push({
      instanceType: "node" as const,
      externalId: shapeExternalId,
      space: BLUEPRINT_SPACE,
      sources: [
        {
          source: {
            type: "view" as const,
            space: CANVAS_SHAPE_VIEW.space,
            externalId: CANVAS_SHAPE_VIEW.externalId,
            version: CANVAS_SHAPE_VIEW.version,
          },
          properties: toNodeUpsertProperties(shapeProperties),
        },
      ],
    });

    // Recursively flatten children that exceeded threshold. A child keeps its own default style.
    for (const [childIndex, child] of childrenToFlatten.entries()) {
      await this.flattenShape(
        blueprint,
        child,
        blueprintExternalId,
        shapeExternalId,
        index * 1000 + childIndex,
        nodes,
        shapeRefs,
        this.childDefaultStyles(blueprint, child),
        build
      );
    }
  }

  private childDefaultStyles(
    blueprint: BlueprintDefinition,
    child: OrnateExportShape
  ): Record<string, unknown> {
    const id = child.attrs?.id ?? child.id;
    return (
      (typeof id === "string"
        ? blueprint.defaultStyleAttributesByOrnateShapeId?.[id]
        : undefined) ?? {}
    );
  }

  /**
   * What decides how a top-level shape is built besides its own content: the flatten decision and
   * default style of every shape that becomes its own node. Part of the node cache key, so a
   * nested change (a child's rule group, a grandchild's default style) rebuilds the shape.
   */
  private shapeBuildInputs(blueprint: BlueprintDefinition, shape: OrnateExportShape): unknown[] {
    const inputs: unknown[] = [];
    const walk = (node: OrnateExportShape, isTop: boolean) => {
      const flatten = node.children?.length ? this.shouldFlattenShape(node, blueprint) : false;
      inputs.push(flatten, isTop ? null : this.childDefaultStyles(blueprint, node));
      if (flatten) for (const child of node.children ?? []) walk(child, false);
    };
    walk(shape, true);
    return inputs;
  }

  /**
   * Convert BlueprintDefinition to DMS node structures
   */
  /** Who a new blueprint is created for: its resolvable `createdBy`, else the current user. */
  private blueprintOwner(blueprint: BlueprintDefinition): User {
    return blueprint.createdBy && isResolvableBlueprintUser(blueprint.createdBy)
      ? blueprint.createdBy
      : this.user;
  }

  private rememberBlueprintName(externalId: string, name: string | undefined): void {
    if (!name) return;
    const names = this.knownNamesByBlueprintId.get(externalId) ?? new Set<string>();
    names.add(name);
    this.knownNamesByBlueprintId.set(externalId, names);
  }

  /** A description that was empty or equal to the name follows the name through renames. */
  private descriptionFor(blueprint: BlueprintDefinition, externalId: string): string | undefined {
    const { name, description } = blueprint;
    if (!description) return name;
    return this.knownNamesByBlueprintId.get(externalId)?.has(description) ? name : description;
  }

  private async blueprintDefinitionToNodes(
    blueprint: BlueprintDefinition,
    externalId: string,
    options: BuildNodesOptions
  ): Promise<InstancesUpsertItem[]> {
    const nodes: InstancesUpsertItem[] = [];
    const validOrnateShapeIds = new Set<string>();
    const build = { files: [] as ShapeConfigFile[], prime: options.prime === true };
    const superuser = this.user.role === "superuser";

    const collectOrnateShapeIds = (shapes: OrnateExportShape[] | undefined): void => {
      for (const shape of shapes || []) {
        const ornateShapeId = shape.attrs?.id ?? shape.id;
        if (typeof ornateShapeId === "string" && ornateShapeId.length > 0) {
          validOrnateShapeIds.add(ornateShapeId);
        }
        const children = shape.children;
        if (Array.isArray(children) && children.length > 0) {
          collectOrnateShapeIds(children);
        }
      }
    };

    // Immutable owner invariant: createdBy is written exactly once, at creation, and is never
    // rewritten afterward. Detect whether the DigitalBlueprint node already exists in DMS —
    // if it does, omit createdBy from the upsert below entirely so the merge (`replace: false`,
    // see the node-phase upsert further down) preserves the original owner forever. If it
    // doesn't exist yet, this save IS the creation — resolve and persist the owner once
    // (preferring a resolvable blueprint.createdBy, falling back to the current user so the
    // owner can never be "unknown").
    // `save` makes sure these user nodes exist before it writes (see `ensureSaveUsers`).
    const createdByRef: DirectRelation | undefined = options.knownToExist
      ? undefined
      : {
          space: BLUEPRINT_SPACE,
          externalId: getBlueprintUserExternalId(this.blueprintOwner(blueprint)),
        };

    // updatedBy always reflects whoever is saving right now.
    const updatedByRef: DirectRelation = {
      space: BLUEPRINT_SPACE,
      externalId: getBlueprintUserExternalId(this.saver(blueprint)),
    };

    // Create child nodes first to get their references
    const smartTagRefs: DirectRelation[] = [];
    const backgroundFileRefs: DirectRelation[] = [];
    const shapeRefs: DirectRelation[] = [];
    const accessRightRefs: DirectRelation[] = [];

    // Create SmartTag nodes from timeSeriesTags
    for (let index = 0; index < (blueprint.timeSeriesTags || []).length; index += 1) {
      const tag = blueprint.timeSeriesTags![index];
      const preferredTagId = `${externalId}_tag_${tag.id || index}`;
      const tagExternalId = await clampBlueprintNodeExternalId(preferredTagId, preferredTagId);
      smartTagRefs.push({ space: BLUEPRINT_SPACE, externalId: tagExternalId });

      nodes.push({
        instanceType: "node" as const,
        externalId: tagExternalId,
        space: BLUEPRINT_SPACE,
        sources: [
          {
            source: {
              type: "view" as const,
              space: SMART_TAG_VIEW.space,
              externalId: SMART_TAG_VIEW.externalId,
              version: SMART_TAG_VIEW.version,
            },
            properties: toNodeUpsertProperties({
              label: tag.id,
              linkedResourceExternalId:
                "externalId" in tag.timeSeriesReference
                  ? tag.timeSeriesReference.externalId
                  : String(tag.timeSeriesReference.id),
              linkedResourceSpace: tag.linkedResourceSpace || getCdmSpace(),
              linkedResourceType: "TIMESERIES",
              linkedResourceViewSpace: tag.linkedResourceViewSpace,
              linkedResourceViewExternalId: tag.linkedResourceViewExternalId,
              linkedResourceViewVersion: tag.linkedResourceViewVersion,
              positionX: tag.tagPosition.x,
              positionY: tag.tagPosition.y,
              pointerX: tag.pointerPosition.x,
              pointerY: tag.pointerPosition.y,
              color: tag.color,
              sticky: tag.sticky || false,
              linkUrl: tag.linkUrl || tag.link?.URL,
              comment: tag.comment,
            }),
          },
        ],
      });
    }

    // Create BackgroundFile nodes from nonPDFFiles
    const ornateList = blueprint.ornateShapes ?? [];
    collectOrnateShapeIds(ornateList);

    for (let index = 0; index < (blueprint.nonPDFFiles || []).length; index += 1) {
      const file = blueprint.nonPDFFiles![index];
      const matchingShape = ornateList.find(
        (shape: {
          attrs?: {
            type?: string;
            fileReference?: { externalId?: string };
            width?: number;
            height?: number;
            scaleX?: number;
            scaleY?: number;
          };
          children?: unknown[];
        }) =>
          shape.attrs?.type === "FILE_URL" &&
          shape.attrs?.fileReference?.externalId === file.fileExternalId
      );
      if (!matchingShape) {
        continue;
      }

      const preferredBgId = `${externalId}_bgfile_${file.fileExternalId || index}`;
      const fileNodeExternalId = await clampBlueprintNodeExternalId(preferredBgId, preferredBgId);
      backgroundFileRefs.push({ space: BLUEPRINT_SPACE, externalId: fileNodeExternalId });

      const scaleX = matchingShape.attrs?.scaleX ?? 1;
      const scaleY = matchingShape.attrs?.scaleY ?? 1;
      const extracted = extractFileUrlDisplayDimensions(matchingShape, scaleX, scaleY);
      const width = extracted.width > 0 ? extracted.width : 800;
      const height = extracted.height > 0 ? extracted.height : 600;

      nodes.push({
        instanceType: "node" as const,
        externalId: fileNodeExternalId,
        space: BLUEPRINT_SPACE,
        sources: [
          {
            source: {
              type: "view" as const,
              space: BACKGROUND_FILE_VIEW.space,
              externalId: BACKGROUND_FILE_VIEW.externalId,
              version: BACKGROUND_FILE_VIEW.version,
            },
            properties: {
              fileExternalId: file.fileExternalId,
              instanceSpace: getCdmSpace(),
              fileType: "IMAGE",
              viewSpace: getCdmSpace(),
              viewExternalId: "CogniteFile",
              viewVersion: "v1",
              x: file.x,
              y: file.y,
              width,
              height,
              // Store the page number from the matching FileURL shape (for multi-page PDFs)
              pageNumber: matchingShape.attrs?.PDFCurrentPage,
            },
          },
        ],
      });
    }

    // Create CanvasShape nodes from ornateShapes (with conditional flattening)
    const nextShapeNodeCache = new Map<string, ShapeNodeCacheEntry>();
    for (const [index, shape] of (blueprint.ornateShapes || []).entries()) {
      const ornateShapeId =
        (shape as { attrs?: { id?: string }; id?: string }).attrs?.id ??
        (shape as { id?: string }).id ??
        String(index);
      const defaultStyles = blueprint.defaultStyleAttributesByOrnateShapeId?.[ornateShapeId] || {
        fill: "",
        stroke: "",
        text: "",
      };
      // Unchanged shapes reuse the nodes built for them last time (same objects, so the dirty
      // check's serialization is cached too). Only the shapes that changed are rebuilt.
      let cacheKey: string | undefined;
      try {
        cacheKey = JSON.stringify([
          externalId,
          index,
          defaultStyles,
          shape,
          this.shapeBuildInputs(blueprint, shape as OrnateExportShape),
        ]);
      } catch {
        cacheKey = undefined;
      }
      const cached = cacheKey ? this.shapeNodeCache.get(cacheKey) : undefined;
      if (cached && cacheKey) {
        nodes.push(...cached.nodes);
        shapeRefs.push(...cached.refs);
        build.files.push(...cached.files);
        for (const [shapeExternalId, ornateId] of cached.ids) {
          this.ornateIdByShapeExternalId.set(shapeExternalId, ornateId);
        }
        nextShapeNodeCache.set(cacheKey, cached);
        continue;
      }
      const nodesBefore = nodes.length;
      const refsBefore = shapeRefs.length;
      const filesBefore = build.files.length;
      await this.flattenShape(
        blueprint,
        shape as OrnateExportShape,
        externalId,
        null,
        index,
        nodes,
        shapeRefs,
        defaultStyles,
        build
      );
      if (cacheKey) {
        const built = nodes.slice(nodesBefore);
        const ids: [string, string][] = [];
        for (const node of built) {
          const ornateId = this.ornateIdByShapeExternalId.get(node.externalId);
          if (ornateId) ids.push([node.externalId, ornateId]);
        }
        nextShapeNodeCache.set(cacheKey, {
          nodes: built,
          refs: shapeRefs.slice(refsBefore),
          ids,
          files: build.files.slice(filesBefore),
        });
      }
    }
    // Only shapes on the canvas now stay cached.
    this.shapeNodeCache = nextShapeNodeCache;
    this.builtShapeConfigFiles = new Map(build.files.map((file) => [file.externalId, file]));
    // Shapes whose config could not be read are not on the canvas but stay on the blueprint.
    const listedShapeIds = new Set(shapeRefs.map((ref) => ref.externalId));
    for (const shapeExternalId of this.unloadableTopLevelShapesByBlueprint.get(externalId) ?? []) {
      if (!listedShapeIds.has(shapeExternalId)) {
        shapeRefs.push({ space: BLUEPRINT_SPACE, externalId: shapeExternalId });
      }
    }

    // AccessRight nodes. When the users could not be read on load they are left as DMS has them.
    const accessDegraded = this.accessReadDegradedBlueprintIds.has(externalId);
    if (!accessDegraded) {
      const access = this.buildAccessRightItems(externalId, blueprint.accessRights);
      accessRightRefs.push(...access.refs);
      nodes.push(...access.nodes);
    }

    const ruleAuthorExtId = getBlueprintUserExternalId(blueprint.createdBy || this.user);
    const ruleGroups = blueprint.ruleGroups || [];
    const validRuleGroupIds = new Set(ruleGroups.map((rg) => rg.id));

    for (let groupOrder = 0; groupOrder < ruleGroups.length; groupOrder += 1) {
      const ruleGroup = ruleGroups[groupOrder];
      const ruleGroupId = ruleGroup.id;
      // Library groups belong to the Rule Library: a blueprint only writes its link to them.
      const libraryGroup = isLibraryOwned(
        ruleGroup.isGlobal,
        this.groupOwnership.known(ruleGroupId),
        superuser
      );

      if (!libraryGroup) {
        nodes.push(
          serializeRuleGroupNode(ruleGroup, { createdBy: ruleAuthorExtId, isGlobal: false })
        );
      }

      const { configExtId } = await ruleGroupLinkIds(externalId, ruleGroupId);
      nodes.push({
        instanceType: "node" as const,
        externalId: configExtId,
        space: BLUEPRINT_SPACE,
        sources: [
          {
            source: {
              type: "view" as const,
              space: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.space,
              externalId: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId,
              version: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version,
            },
            properties: {
              blueprint: { space: BLUEPRINT_SPACE, externalId },
              ruleGroup: { space: BLUEPRINT_SPACE, externalId: ruleGroupId },
              // The position is the order; stale or sparse stored values never survive a save.
              displayOrder: groupOrder,
            },
          },
        ],
      });

      if (libraryGroup) continue;

      for (const [ruleIndex, rule] of (ruleGroup.rules || []).entries()) {
        nodes.push(
          ...(await serializeRuleSubtree(rule, ruleIndex, {
            groupId: ruleGroupId,
            createdBy: ruleAuthorExtId,
          }))
        );
      }
    }

    const ruleBundles = blueprint.ruleBundles || [];
    for (let bundleOrder = 0; bundleOrder < ruleBundles.length; bundleOrder += 1) {
      const bundle = ruleBundles[bundleOrder];
      const bundleId = bundle.id;
      // A library bundle's node and members are the Rule Library's; only the link is written.
      const libraryBundle = isLibraryOwned(
        bundle.isGlobal,
        this.bundleOwnership.known(bundleId),
        superuser
      );

      if (!libraryBundle) {
        nodes.push(
          serializeRuleBundleNode(bundle, { createdBy: ruleAuthorExtId, isGlobal: false })
        );
      }

      const bundleCfgExtId = await clampBlueprintNodeExternalId(
        `${externalId}_rbdlcfg_${bundleId}`,
        `${externalId}\0rbdlcfg\0${bundleId}`
      );
      nodes.push({
        instanceType: "node" as const,
        externalId: bundleCfgExtId,
        space: BLUEPRINT_SPACE,
        sources: [
          {
            source: {
              type: "view" as const,
              space: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.space,
              externalId: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId,
              version: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version,
            },
            properties: {
              blueprint: { space: BLUEPRINT_SPACE, externalId },
              ruleBundle: { space: BLUEPRINT_SPACE, externalId: bundleId },
              displayOrder: bundleOrder,
            },
          },
        ],
      });

      for (const gid of libraryBundle ? [] : bundle.ruleGroupIds || []) {
        const bundleGroupEdgeExt = await clampBlueprintNodeExternalId(
          `${externalId}_bndlrg_${bundleId}_${gid}`,
          `${externalId}\0bndlrg\0${bundleId}\0${gid}`
        );
        nodes.push({
          instanceType: "edge" as const,
          externalId: bundleGroupEdgeExt,
          space: BLUEPRINT_SPACE,
          type: BUNDLE_HAS_RULE_GROUP_EDGE,
          startNode: { space: BLUEPRINT_SPACE, externalId: bundleId },
          endNode: { space: BLUEPRINT_SPACE, externalId: gid },
        });
      }

      const blueprintBundleEdgeExt = await clampBlueprintNodeExternalId(
        `${externalId}_hasRuleBundle_${bundleId}`,
        `${externalId}\0hasRuleBundle\0${bundleId}`
      );
      nodes.push({
        instanceType: "edge" as const,
        externalId: blueprintBundleEdgeExt,
        space: BLUEPRINT_SPACE,
        type: BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
        startNode: { space: BLUEPRINT_SPACE, externalId },
        endNode: { space: BLUEPRINT_SPACE, externalId: bundleId },
      });
    }

    // Create main blueprint node with direct relation lists
    nodes.push({
      instanceType: "node" as const,
      externalId,
      space: BLUEPRINT_SPACE,
      sources: [
        {
          source: {
            type: "view" as const,
            space: DIGITAL_BLUEPRINT_VIEW.space,
            externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
            version: DIGITAL_BLUEPRINT_VIEW.version,
          },
          properties: toNodeUpsertProperties({
            // CogniteDescribable properties
            name: blueprint.name || "Untitled Blueprint",
            description: this.descriptionFor(blueprint, externalId),
            tags: blueprint.tags || [],
            aliases: blueprint.aliases || [],
            // Creatable properties
            visibility: resolveVisibility(blueprint),
            ...(createdByRef && { createdBy: createdByRef }),
            ...(updatedByRef && { updatedBy: updatedByRef }),
            // `isArchived` and `lastOpened` ("Last edited") are deliberately absent; upserts keep
            // the stored value of omitted properties. Only Delete/Restore write `isArchived` (a
            // first save stamps it false); `save` adds `lastOpened` only when it writes a user change.
            // Custom properties
            smartTags: smartTagRefs,
            backgroundFiles: backgroundFileRefs,
            shapes:
              shapeRefs.length > getLimits().shapesListMax
                ? shapeRefs.slice(0, getLimits().shapesListMax)
                : shapeRefs,
            ...(accessDegraded ? {} : { accessRights: accessRightRefs }),
          }),
        },
      ],
    });

    const diagramAnnotationRectIdsSkipShapeRuleEdges =
      collectDiagramAnnotationRectIdsForSkip(ornateList);

    const missingShapeIds: string[] = [];
    // Assignments to groups the blueprint no longer has: counted here, logged once per save.
    const staleGroupIds = new Set<string>();
    let shapesWithStaleGroups = 0;
    for (const [ornateId, groupIds] of Object.entries(blueprint.shapeRuleGroups || {})) {
      if (!validOrnateShapeIds.has(ornateId)) {
        missingShapeIds.push(ornateId);
        continue;
      }
      if (diagramAnnotationRectIdsSkipShapeRuleEdges.has(ornateId)) {
        continue;
      }
      const validGroupIds = (groupIds || []).filter((rgId) => validRuleGroupIds.has(rgId));
      if (validGroupIds.length < (groupIds || []).length) {
        shapesWithStaleGroups++;
        for (const rgId of groupIds || [])
          if (!validRuleGroupIds.has(rgId)) staleGroupIds.add(rgId);
      }
      const shapeExtId = await buildCanvasShapeDmsExternalId(externalId, ornateId);
      for (const rgId of validGroupIds) {
        const edgeExt = await clampBlueprintNodeExternalId(
          `${externalId}_shrg_${shapeExtId}_${rgId}`,
          `${externalId}\0shrg\0${shapeExtId}\0${rgId}`
        );
        nodes.push({
          instanceType: "edge" as const,
          externalId: edgeExt,
          space: BLUEPRINT_SPACE,
          type: SHAPE_HAS_RULE_GROUP_EDGE,
          startNode: { space: BLUEPRINT_SPACE, externalId: shapeExtId },
          endNode: { space: BLUEPRINT_SPACE, externalId: rgId },
        });
      }
    }
    if (shapesWithStaleGroups > 0) {
      log.warn(
        `[BlueprintDMSService] Skipping assignments to ${staleGroupIds.size} rule group(s) the blueprint no longer has, on ${shapesWithStaleGroups} shape(s), while saving blueprint ${externalId}`,
        [...staleGroupIds].slice(0, 5)
      );
    }
    if (missingShapeIds.length > 0) {
      log.warn(
        `[BlueprintDMSService] Skipping ${missingShapeIds.length} stale shapeRuleGroups entr${missingShapeIds.length === 1 ? "y" : "ies"} for missing shapes while saving blueprint ${externalId}`,
        missingShapeIds.slice(0, 5)
      );
    }

    for (const rg of ruleGroups) {
      const { edgeExtId } = await ruleGroupLinkIds(externalId, rg.id);
      nodes.push({
        instanceType: "edge" as const,
        externalId: edgeExtId,
        space: BLUEPRINT_SPACE,
        type: BLUEPRINT_HAS_RULE_GROUP_EDGE,
        startNode: { space: BLUEPRINT_SPACE, externalId },
        endNode: { space: BLUEPRINT_SPACE, externalId: rg.id },
      });
    }

    return nodes;
  }

  /**
   * Reconstruct shape tree from flattened CanvasShape nodes
   */
  private reconstructShapeTree(
    shapes: CanvasShapeInstance[],
    _backgroundFiles: BackgroundFileInstance[]
  ): OrnateExport {
    // A drawing can exist twice: its own node and an inline copy in its wrapper (a delete or an
    // old save left one behind). The node is the one a save keeps up to date, so it wins.
    const standaloneIds = new Set(
      shapes.filter((s) => s.parentShapeId).map((s) => this.getOrnateShapeIdFromCanvasShape(s))
    );
    const withoutInlineDuplicates = (children: OrnateShapeObject[]): OrnateShapeObject[] =>
      children
        .filter(
          (child) =>
            !standaloneIds.has(String(child.attrs?.id ?? (child as { id?: string }).id ?? ""))
        )
        .map((child) =>
          child.children?.length
            ? { ...child, children: withoutInlineDuplicates(child.children) }
            : child
        );
    // Separate top-level and child shapes
    const topLevel = shapes.filter((s) => !s.parentShapeId);
    const childrenByParent = new Map<string, CanvasShapeInstance[]>();

    shapes
      .filter((s) => s.parentShapeId)
      .forEach((child) => {
        const parentId = child.parentShapeId!;
        if (!childrenByParent.has(parentId)) {
          childrenByParent.set(parentId, []);
        }
        childrenByParent.get(parentId)!.push(child);
      });

    const rebuildShape = (shape: CanvasShapeInstance): OrnateShapeObject => {
      // Start with shapeConfig if it exists, otherwise create base structure
      const baseConfig = (
        shape.shapeConfig
          ? { ...shape.shapeConfig }
          : {
              id: shape.externalId,
              className: shape.className || "Rect",
              attrs: {} as OrnateShapeConfig,
              children: [] as OrnateShapeObject[],
            }
      ) as OrnateShapeObject & { id?: string };

      // Ensure attrs object exists
      if (!baseConfig.attrs) {
        baseConfig.attrs = {} as OrnateShapeConfig;
      }

      const cfgAttrs =
        shape.shapeConfig?.attrs && typeof shape.shapeConfig.attrs === "object"
          ? (shape.shapeConfig.attrs as Record<string, unknown>)
          : {};
      const pickNum = (col: unknown, attr: unknown, def: number): number => {
        if (typeof col === "number" && !Number.isNaN(col)) return col;
        if (typeof attr === "number" && !Number.isNaN(attr)) return attr;
        return def;
      };
      const pickNumOpt = (col: unknown, attr: unknown): number | undefined => {
        if (typeof col === "number" && !Number.isNaN(col)) return col;
        if (typeof attr === "number" && !Number.isNaN(attr)) return attr;
        return undefined;
      };

      // Merge dedicated column values back into attrs (they take precedence when set).
      // Top-level x/y may be undefined while geometry still lives on shapeConfig.attrs — do not wipe attrs.
      baseConfig.attrs = {
        ...(baseConfig.attrs as OrnateShapeConfig),
        type:
          shape.shapeType ||
          (baseConfig.attrs as OrnateShapeConfig).type ||
          shape.className ||
          "RECT",
        x: pickNum(shape.x, cfgAttrs.x, 0),
        y: pickNum(shape.y, cfgAttrs.y, 0),
        ...(() => {
          const w = pickNumOpt(shape.width, cfgAttrs.width);
          const h = pickNumOpt(shape.height, cfgAttrs.height);
          return {
            ...(w !== undefined ? { width: w } : {}),
            ...(h !== undefined ? { height: h } : {}),
          };
        })(),
        rotation: pickNum(shape.rotation, cfgAttrs.rotation, 0),
        scaleX: pickNum(shape.scaleX, cfgAttrs.scaleX, 1),
        scaleY: pickNum(shape.scaleY, cfgAttrs.scaleY, 1),
        fill: shape.fill,
        stroke: shape.stroke,
        strokeWidth: shape.strokeWidth,
        text: shape.text,
        containerId: shape.containerId,
        fileName:
          (typeof cfgAttrs.fileName === "string" ? cfgAttrs.fileName : undefined) ??
          (typeof (baseConfig as { fileName?: string }).fileName === "string"
            ? (baseConfig as { fileName?: string }).fileName
            : undefined),
        fileReference: (() => {
          const isFileUrl =
            shape.shapeType === "FILE_URL" ||
            (baseConfig.attrs as OrnateShapeConfig).type === "FILE_URL";
          if (!isFileUrl) {
            return undefined;
          }
          const rawRef =
            shape.fileReference ?? (cfgAttrs.fileReference as DirectRelation | undefined);
          return resolveOrnateFileReference(rawRef);
        })(),
        // Restore pageNumber for FILE_URL shapes (used as PDFCurrentPage) or other shapes
        ...(shape.pageNumber !== undefined && shape.pageNumber !== null
          ? {
              PDFCurrentPage: shape.pageNumber, // For FILE_URL shapes
              pageNumber: shape.pageNumber, // For other shapes
            }
          : {}),
      } as OrnateShapeConfig;

      baseConfig.attrs = mergeTier1IntoOrnateAttrs(
        baseConfig.attrs as Record<string, unknown>,
        shape
      ) as OrnateShapeConfig;

      // Ensure className is set
      baseConfig.className = shape.className || baseConfig.className || "Rect";

      // Ensure id is set
      if (!baseConfig.id) {
        baseConfig.id = shape.externalId;
      }
      // Konva / rule keys use attrs.id; minimal shapeConfig may only persist id on root
      if (baseConfig.attrs.id == null && typeof baseConfig.id === "string") {
        baseConfig.attrs.id = baseConfig.id;
      }

      // Merge flattened children back into the shape
      const flattenedChildren = childrenByParent.get(shape.externalId) || [];
      if (flattenedChildren.length > 0) {
        baseConfig.children = stripEphemeralOrnateExportNodes(
          sortSiblingsByZOrderAttr([
            ...withoutInlineDuplicates(baseConfig.children || []),
            ...flattenedChildren.map(rebuildShape),
          ])
        );
      } else if (baseConfig.children?.length) {
        baseConfig.children = stripEphemeralOrnateExportNodes(baseConfig.children);
      }

      return baseConfig as OrnateShapeObject;
    };

    // Arranged blueprints persist `zOrder`; legacy ones have none and keep their stored order.
    return stripEphemeralOrnateExportNodes(sortSiblingsByZOrderAttr(topLevel.map(rebuildShape)));
  }

  /**
   * Convert DMS nodes back to BlueprintDefinition
   */
  private nodesToBlueprintDefinition(
    blueprint: DigitalBlueprintInstance,
    smartTags: SmartTagInstance[],
    backgroundFiles: BackgroundFileInstance[],
    shapes: CanvasShapeInstance[],
    accessRights: Array<{
      externalId: string;
      space: string;
      user: DirectRelation;
      accessLevel: string;
      userData?: CDFUserInstance;
    }>,
    createdByUser: CDFUserInstance | undefined,
    ruleGroups: RuleGroup[],
    shapeRuleGroups: Record<string, string[]>,
    ruleBundles: RuleBundle[] = []
  ): BlueprintDefinition {
    // Convert CanvasShape nodes back to ornateShapes (with tree reconstruction)
    const ornateShapes = this.reconstructShapeTree(shapes, backgroundFiles);

    // Convert BackgroundFile nodes back to nonPDFFiles
    const nonPDFFiles: NonPDFFile[] = backgroundFiles.map((file) => ({
      x: file.x,
      y: file.y,
      fileId: 0, // Legacy field, not used
      fileExternalId: file.fileExternalId,
      pageNumber: file.pageNumber, // Restore the page number for multi-page PDFs
    }));

    // Convert SmartTag nodes back to TimeSeriesTags
    const timeSeriesTags: TimeSeriesTag[] = smartTags.map((tag) => ({
      id: tag.label || tag.externalId,
      timeSeriesReference: { externalId: tag.linkedResourceExternalId },
      tagPosition: {
        x: tag.positionX,
        y: tag.positionY,
      },
      pointerPosition: {
        x: tag.pointerX,
        y: tag.pointerY,
      },
      color: tag.color || "#000000",
      sticky: tag.sticky,
      linkUrl: tag.linkUrl,
      link: tag.linkUrl ? { URL: tag.linkUrl } : undefined,
      comment: tag.comment,
      linkedResourceSpace: tag.linkedResourceSpace,
      linkedResourceViewSpace: tag.linkedResourceViewSpace,
      linkedResourceViewExternalId: tag.linkedResourceViewExternalId,
      linkedResourceViewVersion: tag.linkedResourceViewVersion,
    }));

    // Build defaultStyles map (keys match ornate shape ids / Inspector node.id())
    const defaultStyleAttributesByOrnateShapeId: Record<
      string,
      { fill?: string; stroke?: string; text?: string }
    > = {};
    shapes.forEach((shape) => {
      const hasDefaults = shape.defaultFill || shape.defaultStroke || shape.defaultText;
      if (hasDefaults) {
        const ornateId = this.getOrnateShapeIdFromCanvasShape(shape);
        defaultStyleAttributesByOrnateShapeId[ornateId] = {
          fill: shape.defaultFill,
          stroke: shape.defaultStroke,
          text: shape.defaultText,
        };
      }
    });

    return {
      externalId: blueprint.externalId,
      name: blueprint.name || "Untitled Blueprint",
      description: blueprint.description,
      tags: blueprint.tags,
      aliases: blueprint.aliases,
      createdBy: resolveCreatedByUser(createdByUser, blueprint.createdBy),
      lastOpened: blueprint.lastOpened ? new Date(blueprint.lastOpened).getTime() : Date.now(),
      ...visibilityAccessFields(blueprint),
      isArchived: blueprint.isArchived,
      accessRights: accessRights.map((ar) => ({
        email: ar.userData?.email || ar.user?.externalId || UNRESOLVED_BLUEPRINT_USER_EXTERNAL_ID,
        access: ar.accessLevel as AccessRightType,
        // The stored relation: a save writes the same user back even when the user list failed.
        userExternalId: ar.userData?.externalId ?? ar.user?.externalId,
      })),
      ornateShapes,
      nonPDFFiles,
      backgroundFilesData: backgroundFiles,
      timeSeriesTags,
      defaultStyleAttributesByOrnateShapeId,
      ruleGroups,
      ruleBundles: ruleBundles.length > 0 ? ruleBundles : undefined,
      shapeRuleGroups: inheritDiagramAnnotationShapeRuleGroups({
        ornateShapes,
        shapeRuleGroups,
        ruleGroups,
        ruleBundles,
      }),
    };
  }

  /**
   * List rule groups marked global in DMS, excluding ids already linked to this blueprint.
   */
  async listGlobalImportableRuleGroups(
    _blueprintExternalId: string,
    alreadyLinkedGroupExternalIds: string[]
  ): Promise<Array<{ id: string; name: string; tags?: string[] }>> {
    const linked = new Set(alreadyLinkedGroupExternalIds);
    let items: DmsInstancesListPage["items"];
    try {
      items = await paginateInstancesList((cursor) =>
        withDmsLeafRetry("list global rule groups", () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: BLUEPRINT_RULE_GROUP_VIEW.space,
                  externalId: BLUEPRINT_RULE_GROUP_VIEW.externalId,
                  version: BLUEPRINT_RULE_GROUP_VIEW.version,
                },
              },
            ],
            filter: {
              equals: {
                property: blueprintRuleGroupViewPropertyPath("isGlobal"),
                value: true,
              },
            },
            limit: 500,
            cursor,
          })
        )
      );
    } catch (error) {
      log.warn("[BlueprintDMSService] listGlobalImportableRuleGroups failed", error);
      return [];
    }
    const out: Array<{ id: string; name: string; tags?: string[] }> = [];
    for (const node of items) {
      const ext = (node as { externalId?: string }).externalId;
      if (!ext || linked.has(ext)) continue;
      const rg = extractInstanceProps<BlueprintRuleGroupInstance>(
        assertCDFNode(node),
        BLUEPRINT_RULE_GROUP_VIEW
      );
      const tags = Array.isArray((rg as Record<string, unknown>).tags)
        ? ((rg as Record<string, unknown>).tags as string[])
        : undefined;
      out.push({ id: ext, name: rg.name || "Rule group", ...(tags ? { tags } : {}) });
    }
    return out;
  }

  /**
   * List global rule bundles with their associated rule group IDs.
   * Used for the bundle filter dropdown in PopulateTimeSeriesModal.
   */
  async listGlobalImportableRuleBundlesWithGroupIds(
    _blueprintExternalId: string,
    alreadyLinkedBundleExternalIds: string[]
  ): Promise<Array<{ id: string; name: string; description?: string; ruleGroupIds: string[] }>> {
    const linked = new Set(alreadyLinkedBundleExternalIds);
    let bundleItems: DmsInstancesListPage["items"];
    try {
      bundleItems = await paginateInstancesList((cursor) =>
        withDmsLeafRetry("list global rule bundles with group ids", () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: BLUEPRINT_RULE_BUNDLE_VIEW.space,
                  externalId: BLUEPRINT_RULE_BUNDLE_VIEW.externalId,
                  version: BLUEPRINT_RULE_BUNDLE_VIEW.version,
                },
              },
            ],
            filter: {
              equals: {
                property: blueprintRuleBundleViewPropertyPath("isGlobal"),
                value: true,
              },
            },
            limit: 500,
            cursor,
          })
        )
      );
    } catch (error) {
      log.warn("[BlueprintDMSService] listGlobalImportableRuleBundlesWithGroupIds failed", error);
      return [];
    }

    const bundles: Array<{
      id: string;
      name: string;
      description?: string;
      ruleGroupIds: string[];
    }> = [];
    const bundleIds: string[] = [];

    for (const node of bundleItems) {
      const ext = (node as { externalId?: string }).externalId;
      if (!ext || linked.has(ext)) continue;
      bundleIds.push(ext);
      const bi = extractInstanceProps<BlueprintRuleBundleInstance>(
        assertCDFNode(node),
        BLUEPRINT_RULE_BUNDLE_VIEW
      );
      bundles.push({
        id: ext,
        name: bi.name || "Bundle",
        description: typeof bi.description === "string" ? bi.description : undefined,
        ruleGroupIds: [],
      });
    }

    if (bundleIds.length === 0) return [];

    // Query BUNDLE_HAS_RULE_GROUP edges to find which rule groups belong to each bundle
    const bundleIdToGroups = new Map<string, string[]>();
    for (const bId of bundleIds) {
      bundleIdToGroups.set(bId, []);
    }

    try {
      const edges = await listEdges(this.client, BUNDLE_HAS_RULE_GROUP_EDGE, undefined, {
        limit: 500,
        label: "list bundle.hasRuleGroup edges",
      });
      for (const edge of edges) {
        const bundleId = edge.startNode?.externalId;
        const groupId = edge.endNode?.externalId;

        if (bundleId && groupId && bundleIdToGroups.has(bundleId)) {
          const groups = bundleIdToGroups.get(bundleId)!;
          if (!groups.includes(groupId)) {
            groups.push(groupId);
          }
        }
      }
    } catch (error) {
      log.warn("[BlueprintDMSService] Failed to list bundle.hasRuleGroup edges", error);
    }

    // Populate ruleGroupIds from the map
    for (const bundle of bundles) {
      bundle.ruleGroupIds = bundleIdToGroups.get(bundle.id) || [];
    }

    return bundles;
  }

  private async upsertRuleGroupBlueprintMembership(
    blueprintExternalId: string,
    ruleGroupId: string,
    displayOrder: number
  ): Promise<void> {
    await this.upsertRuleGroupBlueprintMembershipBatch(blueprintExternalId, [
      { gid: ruleGroupId, order: displayOrder },
    ]);
  }

  /**
   * Builds the config-node + edge item pair for every entry and upserts them all in chunked
   * (<=1000 item) requests. Uses the same 409-tolerant retry as `saveUnsynchronized`'s chunk
   * upsert — a conflict here means the node/edge is already linked from a prior partial import or
   * concurrent write, which is safe to treat as success.
   */
  private async upsertRuleGroupBlueprintMembershipBatch(
    blueprintExternalId: string,
    entries: Array<{ gid: string; order: number }>
  ): Promise<void> {
    if (entries.length === 0) return;
    const externalId = blueprintExternalId;

    const items: InstancesUpsertItem[] = [];
    for (const { gid, order } of entries) {
      const { configExtId, edgeExtId } = await ruleGroupLinkIds(externalId, gid);
      items.push(
        {
          instanceType: "node" as const,
          externalId: configExtId,
          space: BLUEPRINT_SPACE,
          sources: [
            {
              source: {
                type: "view" as const,
                space: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.space,
                externalId: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.externalId,
                version: BLUEPRINT_RULE_GROUP_CONFIG_VIEW.version,
              },
              properties: {
                blueprint: { space: BLUEPRINT_SPACE, externalId },
                ruleGroup: { space: BLUEPRINT_SPACE, externalId: gid },
                displayOrder: order,
              },
            },
          ],
        },
        {
          instanceType: "edge" as const,
          externalId: edgeExtId,
          space: BLUEPRINT_SPACE,
          type: BLUEPRINT_HAS_RULE_GROUP_EDGE,
          startNode: { space: BLUEPRINT_SPACE, externalId },
          endNode: { space: BLUEPRINT_SPACE, externalId: gid },
        }
      );
    }

    const CHUNK_SIZE = 1000;
    const chunks: InstancesUpsertItem[][] = [];
    for (let i = 0; i < items.length; i += CHUNK_SIZE) {
      chunks.push(items.slice(i, i + CHUNK_SIZE));
    }

    await runWithPool(chunks, 2, async (chunk, i) => {
      let conflictAttempt = 0;
      for (;;) {
        try {
          await withDmsLeafRetry(
            `upsert rule group blueprint membership batch chunk ${i + 1}/${chunks.length}`,
            () =>
              this.client.instances.upsert({
                items: chunk,
                autoCreateDirectRelations: true,
                replace: false,
              })
          );
          return;
        } catch (error) {
          // Already linked (e.g. partial prior import or concurrent upsert) — treat as success.
          if (isConcurrencyConflict(error)) {
            if (conflictAttempt < 2) {
              conflictAttempt += 1;
              await sleep(200 * conflictAttempt);
              continue;
            }
            return;
          }
          throw error;
        }
      }
    });
  }

  private async upsertRuleBundleBlueprintMembership(
    blueprintExternalId: string,
    bundleId: string,
    displayOrder: number
  ): Promise<void> {
    const externalId = blueprintExternalId;
    const bundleCfgExtId = await clampBlueprintNodeExternalId(
      `${externalId}_rbdlcfg_${bundleId}`,
      `${externalId}\0rbdlcfg\0${bundleId}`
    );
    const blueprintBundleEdgeExt = await clampBlueprintNodeExternalId(
      `${externalId}_hasRuleBundle_${bundleId}`,
      `${externalId}\0hasRuleBundle\0${bundleId}`
    );
    try {
      await withDmsLeafRetry("upsert rule bundle blueprint membership", () =>
        this.client.instances.upsert({
          items: [
            {
              instanceType: "node" as const,
              externalId: bundleCfgExtId,
              space: BLUEPRINT_SPACE,
              sources: [
                {
                  source: {
                    type: "view" as const,
                    space: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.space,
                    externalId: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId,
                    version: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version,
                  },
                  properties: {
                    blueprint: { space: BLUEPRINT_SPACE, externalId },
                    ruleBundle: { space: BLUEPRINT_SPACE, externalId: bundleId },
                    displayOrder,
                  },
                },
              ],
            },
            {
              instanceType: "edge" as const,
              externalId: blueprintBundleEdgeExt,
              space: BLUEPRINT_SPACE,
              type: BLUEPRINT_HAS_RULE_BUNDLE_EDGE,
              startNode: { space: BLUEPRINT_SPACE, externalId },
              endNode: { space: BLUEPRINT_SPACE, externalId: bundleId },
            },
          ],
        })
      );
    } catch (error) {
      if (isConcurrencyConflict(error)) return;
      throw error;
    }
  }

  /**
   * Lists bundle→ruleGroup edges with pagination. Does not retry — use
   * {@link listBundleMemberRefsWithRetry} for import (read-after-write lag).
   */
  private async listBundleMemberRefsPaged(bundleId: string): Promise<DirectRelation[]> {
    const refs: DirectRelation[] = [];
    const seen = new Set<string>();
    try {
      const grEdges = await listEdges(
        this.client,
        BUNDLE_HAS_RULE_GROUP_EDGE,
        { space: BLUEPRINT_SPACE, externalId: bundleId },
        { label: "list bundle.hasRuleGroup for import (paged)" }
      );
      for (const ed of grEdges) {
        const end = ed.endNode;
        if (!end?.externalId) continue;
        const space =
          end.space && String(end.space).length > 0 ? String(end.space) : BLUEPRINT_SPACE;
        const key = `${space}:${end.externalId}`;
        if (seen.has(key)) continue;
        seen.add(key);
        refs.push({ space, externalId: end.externalId });
      }
    } catch (error) {
      log.warn(`[BlueprintDMSService] listBundleMemberRefsPaged failed for ${bundleId}`, error);
    }
    return refs;
  }

  /** Same edge query as {@link listBundleMemberRefsPaged}, with backoff until members appear or attempts exhausted. */
  private async listBundleMemberRefsWithRetry(bundleId: string): Promise<DirectRelation[]> {
    const maxAttempts = 15;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const refs = await this.listBundleMemberRefsPaged(bundleId);
      if (refs.length > 0) {
        return refs;
      }
      if (attempt < maxAttempts - 1) {
        await sleep(Math.min(400, 28 + attempt * 26));
      }
    }
    return [];
  }

  /**
   * Resolve bundle name/description/members from global bundle node + edges (does not depend on
   * blueprint→bundle graph queries).
   */
  private async hydrateImportedBundleRowFromDms(
    bundleId: string,
    blueprintExternalId: string,
    bundleDisplayOrder: number,
    fallbackMemberIds: string[]
  ): Promise<RuleBundle> {
    try {
      const bundleRes = await withDmsLeafRetry("retrieve imported BlueprintRuleBundle", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_BUNDLE_VIEW.space,
                externalId: BLUEPRINT_RULE_BUNDLE_VIEW.externalId,
                version: BLUEPRINT_RULE_BUNDLE_VIEW.version,
              },
            },
          ],
          items: [
            {
              instanceType: "node" as const,
              externalId: bundleId,
              space: BLUEPRINT_SPACE,
            },
          ],
        })
      );
      const bNode = bundleRes.items?.[0];
      if (!bNode) {
        throw new Error("bundle retrieve empty");
      }
      const bi = extractInstanceProps<BlueprintRuleBundleInstance>(
        assertCDFNode(bNode),
        BLUEPRINT_RULE_BUNDLE_VIEW
      );
      let ruleGroupIds = [...fallbackMemberIds];
      try {
        const memberRefs = await this.listBundleMemberRefsPaged(bundleId);
        if (memberRefs.length > 0) {
          ruleGroupIds = memberRefs.map((r) => r.externalId);
        }
      } catch {
        /* keep fallbackMemberIds */
      }
      let cfg: BlueprintRuleBundleConfigInstance | undefined;
      try {
        const cfgRes = await withDmsLeafRetry(
          "list BlueprintRuleBundleConfig (bundle hydrate)",
          () =>
            this.client.instances.list({
              instanceType: "node",
              sources: [
                {
                  source: {
                    type: "view",
                    space: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.space,
                    externalId: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.externalId,
                    version: BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW.version,
                  },
                },
              ],
              filter: {
                and: [
                  {
                    equals: {
                      property: blueprintRuleBundleConfigBlueprintFilterPath(),
                      value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
                    },
                  },
                  {
                    equals: {
                      property: blueprintRuleBundleConfigRuleBundleFilterPath(),
                      value: { space: BLUEPRINT_SPACE, externalId: bundleId },
                    },
                  },
                ],
              },
              limit: 10,
            })
        );
        const first = cfgRes.items?.[0];
        if (first) {
          cfg = extractInstanceProps<BlueprintRuleBundleConfigInstance>(
            assertCDFNode(first),
            BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW
          );
        }
      } catch {
        /* optional */
      }

      this.bundleOwnership.remember(bundleId, bi.isGlobal === true);
      return {
        id: bundleId,
        name: bi.name || "Bundle",
        description: typeof bi.description === "string" ? bi.description : undefined,
        ruleGroupIds,
        bulkApply: bi.bulkApply !== false, // default true
        enabled: cfg?.enabled !== false,
        displayOrder: cfg?.displayOrder ?? bundleDisplayOrder,
        isGlobal: bi.isGlobal === true,
        ...(Array.isArray(bi.tags) ? { tags: bi.tags } : {}),
      };
    } catch (error) {
      log.warn(
        `[BlueprintDMSService] hydrateImportedBundleRowFromDms failed for ${bundleId}`,
        error
      );
      return {
        id: bundleId,
        name: "Imported bundle",
        ruleGroupIds: fallbackMemberIds,
        enabled: true,
        bulkApply: true,
        displayOrder: bundleDisplayOrder,
        isGlobal: true,
      };
    }
  }

  /**
   * Link an existing global (or shared) rule group node to the blueprint via config + edge, then
   * merge the newly-imported group onto the current group list.
   *
   * `existingGroups`, when provided by the caller (the in-memory `blueprint.ruleGroups` the UI
   * already holds), lets us skip the expensive `loadRuleGroupsFromNewGraph` reload of every
   * already-linked group — that reload's cost scales with the number of linked groups and was
   * the dominant cost of a single-group import. When omitted, falls back to the original
   * reload-from-DMS behavior for backward compatibility.
   */
  async importRuleGroupToBlueprint(
    blueprintExternalId: string,
    ruleGroupId: string,
    displayOrder: number,
    existingGroups?: RuleGroup[]
  ): Promise<RuleGroup[]> {
    await this.assertBlueprintNotArchived(blueprintExternalId);
    // Membership write, global group fetch, and base list reload are independent; run concurrently.
    const [, fetchedGroup, base] = await Promise.all([
      this.runAfterQueuedSaves(blueprintExternalId, async () => {
        // On the blueprint again: a save must not delete the edge and config written here by id.
        this.markRuleGroupsRestored(blueprintExternalId, [ruleGroupId]);
        await this.upsertRuleGroupBlueprintMembership(
          blueprintExternalId,
          ruleGroupId,
          displayOrder
        );
      }),
      BlueprintDMSService.fetchGlobalRuleGroupFull(this.client, ruleGroupId),
      existingGroups ?? this.loadRuleGroupsFromNewGraph(blueprintExternalId),
    ]);

    // Fetch the newly-imported group with fetchGlobalRuleGroupFull (authoritative load with
    // fill/stroke), falling back to the (rare, reload-based) forceGroupRefs path if null.
    let importedGroup: RuleGroup | null = fetchedGroup;
    if (!importedGroup) {
      // Fallback: try the forceGroupRefs path if fetchGlobalRuleGroupFull returns null
      const forcedGroups = await this.loadRuleGroupsFromNewGraph(blueprintExternalId, {
        forceGroupRefs: [{ space: BLUEPRINT_SPACE, externalId: ruleGroupId }],
      });
      importedGroup = forcedGroups.find((g) => g.id === ruleGroupId) ?? null;
    }

    const byId = new Map(base.map((g) => [g.id, g]));
    if (importedGroup) {
      this.groupOwnership.remember(importedGroup.id, importedGroup.isGlobal === true);
      this.rememberGlobalRuleGroupsAsSaved([importedGroup]);
      // Imports always start disabled in the blueprint, whatever the library entry says.
      byId.set(importedGroup.id, disableImportedRuleGroup(importedGroup));
    }
    return Array.from(byId.values());
  }

  /**
   * Link bundle + any member groups not yet on this blueprint; then merge member groups and
   * reload bundles from DMS.
   *
   * `existingGroups`, when provided by the caller (the in-memory `blueprint.ruleGroups`), lets us
   * skip the expensive `loadRuleGroupsFromNewGraph` reload of every already-linked group — see
   * the comment on `importRuleGroupToBlueprint` for why this matters. When omitted, falls back to
   * the original reload-from-DMS behavior for backward compatibility.
   */
  async importRuleBundleToBlueprint(
    blueprintExternalId: string,
    bundleId: string,
    alreadyLinkedGroupExternalIds: string[],
    bundleDisplayOrder: number,
    knownMemberGroupIds?: string[],
    existingGroups?: RuleGroup[]
  ): Promise<{ ruleGroups: RuleGroup[]; ruleBundles: RuleBundle[] }> {
    await this.assertBlueprintNotArchived(blueprintExternalId);
    const linked = new Set(alreadyLinkedGroupExternalIds);
    const rawMemberIds =
      knownMemberGroupIds && knownMemberGroupIds.length > 0
        ? knownMemberGroupIds
        : (await this.listBundleMemberRefsWithRetry(bundleId)).map((r) => r.externalId);
    const memberIds = [...new Set(rawMemberIds)];
    let nextOrder = alreadyLinkedGroupExternalIds.length;

    const toWrite = memberIds
      .filter((gid) => !linked.has(gid))
      .map((gid, i) => ({ gid, order: nextOrder + i }));
    nextOrder += toWrite.length;

    // Writes and reads are independent; merge below overwrites new entries with authoritative fetches, so running concurrently is safe.
    const [, , base, fetchedMemberGroups, ruleBundles, bundleRow] = await Promise.all([
      timed("import:group-memberships", () =>
        this.runAfterQueuedSaves(blueprintExternalId, async () => {
          this.markRuleGroupsRestored(
            blueprintExternalId,
            toWrite.map(({ gid }) => gid)
          );
          await this.upsertRuleGroupBlueprintMembershipBatch(blueprintExternalId, toWrite);
        })
      ),
      timed("import:bundle-membership", () =>
        this.upsertRuleBundleBlueprintMembership(blueprintExternalId, bundleId, bundleDisplayOrder)
      ),
      existingGroups ?? this.loadRuleGroupsFromNewGraph(blueprintExternalId),
      // Batched fetch across all member groups (group-node retrieve, output retrieve, and
      // binding list are each done once for the whole set instead of once per group) — replaces
      // the former runWithPool(memberIds, 3, fetchGlobalRuleGroupFull) fan-out, which cost
      // ~4 DMS leaf calls per group (3N+1 total) throttled through the shared 3-way semaphore
      // (e.g. ~12.75s for 48 groups). See loadRuleGroupsFromNewGraphBatched's forceGroupRefs path.
      timed("import:load-member-groups", () =>
        this.loadRuleGroupsFromNewGraph(blueprintExternalId, {
          forceGroupRefs: memberIds.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id })),
        })
      ),
      timed("import:load-bundles", () => this.loadRuleBundles(blueprintExternalId)),
      timed("import:hydrate-bundle-row", () =>
        this.hydrateImportedBundleRowFromDms(
          bundleId,
          blueprintExternalId,
          bundleDisplayOrder,
          memberIds
        )
      ),
    ]);
    toWrite.forEach(({ gid }) => linked.add(gid));
    // Library groups were just read from DMS; importing them must not make the next blueprint
    // save write all of them back (that alone took ~11 s for a 48-group bundle).
    this.rememberGlobalRuleGroupsAsSaved(fetchedMemberGroups);
    const byId = new Map(base.map((g) => [g.id, g]));
    const newGroupIds = new Set(memberIds);
    const fetchedMemberGroupsById = new Map(fetchedMemberGroups.map((g) => [g.id, g]));
    const nullFetchIds: string[] = [];
    for (const gid of memberIds) {
      const fg = fetchedMemberGroupsById.get(gid);
      if (fg != null) {
        byId.set(fg.id, fg);
      } else {
        nullFetchIds.push(gid);
      }
    }
    // Fallback: retry forceGroupRefs for any groups the batched fetch couldn't load
    if (nullFetchIds.length > 0) {
      const fallbackGroups = await this.loadRuleGroupsFromNewGraph(blueprintExternalId, {
        forceGroupRefs: nullFetchIds.map((id) => ({ space: BLUEPRINT_SPACE, externalId: id })),
      });
      this.rememberGlobalRuleGroupsAsSaved(fallbackGroups);
      for (const fg of fallbackGroups) {
        byId.set(fg.id, fg);
      }
    }
    // Imports always start disabled in the blueprint (groups and their rules), whatever the library says.
    const ruleGroups = Array.from(byId.values()).map((g) =>
      newGroupIds.has(g.id) ? disableImportedRuleGroup(g) : g
    );

    const bundleIdx = ruleBundles.findIndex((b) => b.id === bundleId);
    const nextBundles = [...ruleBundles];
    if (bundleIdx >= 0) {
      nextBundles[bundleIdx] = { ...bundleRow, enabled: false };
    } else {
      nextBundles.push({ ...bundleRow, enabled: false });
    }

    return { ruleGroups, ruleBundles: nextBundles };
  }

  /** Whether the DigitalBlueprint root exists and is in Recently deleted. A failed read throws. */
  private async readBlueprintRootState(
    externalId: string
  ): Promise<{ exists: boolean; archived: boolean; name?: string; description?: string }> {
    const response = await withDmsLeafRetry("check DigitalBlueprint node exists (save)", () =>
      this.client.instances.retrieve({
        sources: [
          {
            source: {
              type: "view",
              space: DIGITAL_BLUEPRINT_VIEW.space,
              externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
              version: DIGITAL_BLUEPRINT_VIEW.version,
            },
          },
        ],
        items: [
          {
            externalId,
            space: BLUEPRINT_SPACE,
            instanceType: "node",
          },
        ],
      })
    );
    const root = response.items?.[0];
    if (!root) return { exists: false, archived: false };
    const props = extractInstanceProps<DigitalBlueprintInstance>(
      assertCDFNode(root),
      DIGITAL_BLUEPRINT_VIEW
    );
    return {
      exists: true,
      archived: props.isArchived === true,
      ...(typeof props.name === "string" ? { name: props.name } : {}),
      ...(typeof props.description === "string" ? { description: props.description } : {}),
    };
  }

  /**
   * Checks whether the DigitalBlueprint node for this externalId already exists in DMS.
   * Used to enforce the immutable-owner invariant: createdBy is written only when the node
   * does not exist yet (creation); it is never rewritten on subsequent saves.
   *
   * Throws for a blueprint in Recently deleted, and when the check itself fails: guessing "new"
   * would write into a deleted blueprint and rewrite its owner, so the save waits for a retry.
   */
  private async blueprintNodeExists(externalId: string): Promise<boolean> {
    const state = await this.readBlueprintRootState(externalId);
    if (state.archived) throw new BlueprintArchivedSaveError();
    return state.exists;
  }

  /**
   * Refuses to write to a blueprint in Recently deleted: any write moves the root's
   * `lastUpdatedTime` and `updatedBy`, which Recently deleted shows as "deleted at/by".
   */
  private async assertBlueprintNotArchived(externalId: string): Promise<void> {
    if ((await this.readBlueprintRootState(externalId)).archived) {
      throw new BlueprintArchivedSaveError();
    }
  }

  /**
   * Ensure a BlueprintUser node exists for a user
   *
   * Creates BlueprintUser nodes in sp_blueprint_datamodel space (which implements CDF_User).
   * This allows us to write user nodes while maintaining compatibility with the CDF_User interface.
   *
   * @returns DirectRelation to the BlueprintUser node
   */
  private async ensureUserNode(user: User): Promise<DirectRelation> {
    assertResolvableBlueprintUser(user, "ensureUserNode");
    const userExternalId = getBlueprintUserExternalId(user);

    // Return cached result if available — per-session cache avoids N×retrieve on every save.
    const cached = this.userNodeCacheByEmail.get(userExternalId);
    if (cached) return cached;

    // Try to fetch existing BlueprintUser
    try {
      const response = await withDmsLeafRetry("ensureUserNode retrieve BlueprintUser", () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_USER_VIEW.space,
                externalId: BLUEPRINT_USER_VIEW.externalId,
                version: BLUEPRINT_USER_VIEW.version,
              },
            },
          ],
          items: [
            {
              externalId: userExternalId,
              space: BLUEPRINT_SPACE,
              instanceType: "node",
            },
          ],
        })
      );

      if (response.items && response.items.length > 0) {
        const ref: DirectRelation = { space: BLUEPRINT_SPACE, externalId: userExternalId };
        this.userNodeCacheByEmail.set(userExternalId, ref);
        return ref;
      }
    } catch (error) {
      // User not found, will create below
    }

    // Create new BlueprintUser node
    try {
      await withDmsLeafRetry("ensureUserNode upsert BlueprintUser", () =>
        this.client.instances.upsert({
          items: [
            {
              instanceType: "node" as const,
              space: BLUEPRINT_SPACE,
              externalId: userExternalId,
              sources: [
                {
                  source: {
                    type: "view" as const,
                    space: BLUEPRINT_USER_VIEW.space,
                    externalId: BLUEPRINT_USER_VIEW.externalId,
                    version: BLUEPRINT_USER_VIEW.version,
                  },
                  properties: {
                    email: user.email || userExternalId,
                    // preferences is a direct relation - omit it to let CDF handle null default
                  },
                },
              ],
            },
          ],
        })
      );

      const ref: DirectRelation = { space: BLUEPRINT_SPACE, externalId: userExternalId };
      this.userNodeCacheByEmail.set(userExternalId, ref);
      return ref;
    } catch (error) {
      log.error(
        "[BlueprintDMSService] Failed to create BlueprintUser node:",
        userExternalId,
        error
      );
      throw error;
    }
  }

  /**
   * Ensure a BlueprintUser node exists by email
   */
  private async ensureUserNodeByEmail(email: string): Promise<DirectRelation> {
    return this.ensureUserNode({ email, role: "viewer" as const });
  }

  /**
   * Ensure a BlueprintUser node exists for a user (static, for use at login).
   * Call this when a user authenticates to persist their info in sp_blueprint_datamodel.
   *
   * @returns The externalId of the BlueprintUser node
   */
  static async ensureBlueprintUser(client: CogniteClient, user: User): Promise<string> {
    return BlueprintDMSService.ensureUserNodeStatic(client, user).then((ref) => ref.externalId);
  }

  private static async ensureUserNodeStatic(
    client: CogniteClient,
    user: User
  ): Promise<DirectRelation> {
    assertResolvableBlueprintUser(user, "ensureBlueprintUser");
    const userExternalId = getBlueprintUserExternalId(user);

    try {
      const response = await client.instances.retrieve({
        sources: [
          {
            source: {
              type: "view",
              space: BLUEPRINT_USER_VIEW.space,
              externalId: BLUEPRINT_USER_VIEW.externalId,
              version: BLUEPRINT_USER_VIEW.version,
            },
          },
        ],
        items: [
          {
            externalId: userExternalId,
            space: BLUEPRINT_SPACE,
            instanceType: "node",
          },
        ],
      });

      if (response.items && response.items.length > 0) {
        return { space: BLUEPRINT_SPACE, externalId: userExternalId };
      }
    } catch {
      // Not found, will create
    }

    await client.instances.upsert({
      items: [
        {
          instanceType: "node" as const,
          space: BLUEPRINT_SPACE,
          externalId: userExternalId,
          sources: [
            {
              source: {
                type: "view" as const,
                space: BLUEPRINT_USER_VIEW.space,
                externalId: BLUEPRINT_USER_VIEW.externalId,
                version: BLUEPRINT_USER_VIEW.version,
              },
              properties: {
                email: user.email || userExternalId,
              },
            },
          ],
        },
      ],
    });

    return { space: BLUEPRINT_SPACE, externalId: userExternalId };
  }

  /**
   * Deletes bindings, typed output, and the BlueprintRule node for a global library rule.
   */
  private static async deleteGlobalRuleGraphByExternalId(
    client: CogniteClient,
    ruleExternalId: string
  ): Promise<void> {
    const bindingPath = blueprintRuleBindingRuleFilterPath();
    let bindings: CDFNode[] = [];
    try {
      const bindRes = await withDmsLeafRetry("list bindings for global rule (delete)", () =>
        client.instances.list({
          instanceType: "node",
          sources: [
            {
              source: {
                type: "view",
                space: BLUEPRINT_RULE_BINDING_VIEW.space,
                externalId: BLUEPRINT_RULE_BINDING_VIEW.externalId,
                version: BLUEPRINT_RULE_BINDING_VIEW.version,
              },
            },
          ],
          filter: {
            equals: {
              property: bindingPath,
              value: { space: BLUEPRINT_SPACE, externalId: ruleExternalId },
            },
          },
          limit: 500,
        })
      );
      bindings = assertCDFNodes(bindRes.items || []);
    } catch {
      /* ignore */
    }
    if (bindings.length > 0) {
      await client.instances.delete(
        bindings.map((n) => ({
          instanceType: "node" as const,
          space: n.space,
          externalId: n.externalId,
        }))
      );
    }

    let outputExternalId: string | undefined;
    try {
      const ruleRes = await withDmsLeafRetry("retrieve global rule for delete", () =>
        client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view" as const,
                space: BLUEPRINT_RULE_VIEW.space,
                externalId: BLUEPRINT_RULE_VIEW.externalId,
                version: BLUEPRINT_RULE_VIEW.version,
              },
            },
          ],
          items: [
            { instanceType: "node" as const, externalId: ruleExternalId, space: BLUEPRINT_SPACE },
          ],
        })
      );
      const ruleNode = ruleRes.items?.[0];
      if (ruleNode) {
        const r = extractInstanceProps<BlueprintRuleInstance>(
          assertCDFNode(ruleNode),
          BLUEPRINT_RULE_VIEW
        );
        outputExternalId = r.outputTyped?.externalId;
      }
    } catch {
      /* fall back to conventional output id */
    }
    const outId = outputExternalId ?? `${ruleExternalId}_output`;
    try {
      await client.instances.delete([
        { instanceType: "node" as const, space: BLUEPRINT_SPACE, externalId: outId },
      ]);
    } catch {
      /* ignore */
    }
    try {
      await client.instances.delete([
        { instanceType: "node" as const, space: BLUEPRINT_SPACE, externalId: ruleExternalId },
      ]);
    } catch {
      /* ignore */
    }
  }

  /**
   * Upsert a rule group as a global (library) entry — not tied to any specific blueprint.
   * Also upserts all rules and their outputs/bindings attached to the group.
   * Only superusers should call this.
   */
  static async saveGlobalRuleGroup(client: CogniteClient, group: RuleGroup): Promise<void> {
    const desiredRuleIds = new Set((group.rules ?? []).map((r) => r.id).filter(Boolean));

    const ruleGroupPath = [
      BLUEPRINT_SPACE,
      `${BLUEPRINT_RULE_VIEW.externalId}/${BLUEPRINT_RULE_VIEW.version}`,
      "ruleGroup",
    ];
    let dmsRuleIdsBefore: string[] = [];
    try {
      const ruleItems = await paginateInstancesList((cursor) =>
        withDmsLeafRetry("list rules for global group (pre-save)", () =>
          client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view" as const,
                  space: BLUEPRINT_RULE_VIEW.space,
                  externalId: BLUEPRINT_RULE_VIEW.externalId,
                  version: BLUEPRINT_RULE_VIEW.version,
                },
              },
            ],
            filter: {
              equals: {
                property: ruleGroupPath,
                value: { space: BLUEPRINT_SPACE, externalId: group.id },
              },
            },
            limit: 1000,
            cursor,
          })
        )
      );
      dmsRuleIdsBefore = ruleItems
        .map((n) => (n as { externalId?: string }).externalId ?? "")
        .filter(Boolean);
    } catch {
      /* proceed with upsert */
    }
    const orphanRuleIds = dmsRuleIdsBefore.filter((id) => !desiredRuleIds.has(id));

    // The same serializer as the blueprint save: every field round-trips and tags always written.
    const nodes: InstancesUpsertItem[] = [
      serializeRuleGroupNode(group, { createdBy: LIBRARY_RULE_GROUP_AUTHOR, isGlobal: true }),
    ];
    for (const [ruleIndex, rule] of (group.rules ?? []).entries()) {
      nodes.push(...(await serializeRuleSubtree(rule, ruleIndex, { groupId: group.id })));
    }

    const deduped = new Map<string, InstancesUpsertItem>();
    for (const node of nodes) deduped.set(`${node.space}:${node.externalId}`, node);

    await withDmsLeafRetry("save global rule group", () =>
      client.instances.upsert({ items: [...deduped.values()] })
    );

    await BlueprintDMSService.pruneUnwrittenRuleBindings(
      client,
      (group.rules ?? []).map((rule) => rule.id),
      new Set(deduped.keys())
    );

    for (const orphanId of orphanRuleIds) {
      await BlueprintDMSService.deleteGlobalRuleGraphByExternalId(client, orphanId);
    }
  }

  /**
   * Deletes bindings of `ruleIds` that the save just made did not write (`written`, keyed
   * `space:externalId`): a removed binding, or one under the old `<rule>_binding_<property>` id.
   * Best-effort: a failure leaves extra bindings, which the next save of the rules removes.
   */
  static async pruneUnwrittenRuleBindings(
    client: CogniteClient,
    ruleIds: string[],
    written: ReadonlySet<string>
  ): Promise<number> {
    const stale: InstancesDeleteItem[] = [];
    try {
      for (let c = 0; c < ruleIds.length; c += 1000) {
        const values = ruleIds
          .slice(c, c + 1000)
          .map((externalId) => ({ space: BLUEPRINT_SPACE, externalId }));
        const items = await paginateInstancesList((cursor) =>
          withDmsLeafRetry("list rule bindings (prune)", () =>
            client.instances.list({
              instanceType: "node",
              sources: [{ source: viewSource(BLUEPRINT_RULE_BINDING_VIEW) }],
              filter: { in: { property: blueprintRuleBindingRuleFilterPath(), values } },
              limit: 1000,
              cursor,
            })
          )
        );
        for (const item of items) {
          const { space, externalId } = item as { space: string; externalId: string };
          if (!written.has(`${space}:${externalId}`)) {
            stale.push({ instanceType: "node", space, externalId });
          }
        }
      }
      if (stale.length > 0) {
        await deleteInstancesResilient((chunk) => client.instances.delete(chunk), stale, {
          label: "delete stale rule bindings",
        });
      }
    } catch (error) {
      log.warn("[BlueprintDMSService] Could not remove stale rule bindings", error);
      return 0;
    }
    return stale.length;
  }

  /**
   * Delete a global rule group and its rules from DMS.
   * Always fetches rule IDs directly from DMS — the caller-supplied list is used only as a
   * fallback, since client state may be incomplete when Phase B hasn't loaded yet.
   * Only superusers should call this.
   */
  static async deleteGlobalRuleGroup(
    client: CogniteClient,
    groupId: string,
    callerRuleIds: string[]
  ): Promise<void> {
    // Always look up actual rule nodes from DMS to avoid orphans when caller list is stale.
    const ruleGroupFilterPath = [
      BLUEPRINT_SPACE,
      `${BLUEPRINT_RULE_VIEW.externalId}/${BLUEPRINT_RULE_VIEW.version}`,
      "ruleGroup",
    ];
    let dmsRuleIds: string[] = [];
    try {
      const ruleItems = await paginateInstancesList((cursor) =>
        withDmsLeafRetry("list rules for group (deleteGlobalRuleGroup)", () =>
          client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view" as const,
                  space: BLUEPRINT_RULE_VIEW.space,
                  externalId: BLUEPRINT_RULE_VIEW.externalId,
                  version: BLUEPRINT_RULE_VIEW.version,
                },
              },
            ],
            filter: {
              equals: {
                property: ruleGroupFilterPath,
                value: { space: BLUEPRINT_SPACE, externalId: groupId },
              },
            },
            limit: 1000,
            cursor,
          })
        )
      );
      dmsRuleIds = ruleItems
        .map((n) => (n as { externalId?: string }).externalId ?? "")
        .filter(Boolean);
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] deleteGlobalRuleGroup: rule lookup failed, using caller list",
        error
      );
      dmsRuleIds = callerRuleIds;
    }
    // Union of DMS-fetched and caller-provided IDs to ensure full cleanup.
    const allRuleIds = [...new Set([...dmsRuleIds, ...callerRuleIds])];
    const itemsToDelete = [
      { instanceType: "node" as const, externalId: groupId, space: BLUEPRINT_SPACE },
      ...allRuleIds.map((rid) => ({
        instanceType: "node" as const,
        externalId: rid,
        space: BLUEPRINT_SPACE,
      })),
    ];
    await withDmsLeafRetry("delete global rule group", () =>
      client.instances.delete(itemsToDelete)
    );
  }

  /**
   * Lists `bundle.hasRuleGroup` edges for a global bundle with cursor paging (not limited to 1000).
   */
  private static async listGlobalBundleHasRuleGroupEdges(
    client: CogniteClient,
    bundleId: string
  ): Promise<Array<{ externalId: string; groupId: string }>> {
    const out: Array<{ externalId: string; groupId: string }> = [];
    try {
      const edges = await listEdges(
        client,
        BUNDLE_HAS_RULE_GROUP_EDGE,
        { space: BLUEPRINT_SPACE, externalId: bundleId },
        { label: "list bundle.hasRuleGroup edges (paged)" }
      );
      for (const ed of edges) {
        const externalId = ed.externalId ?? "";
        const groupId = ed.endNode?.externalId ?? "";
        if (externalId && groupId) {
          out.push({ externalId, groupId });
        }
      }
    } catch (error) {
      log.warn(
        `[BlueprintDMSService] listGlobalBundleHasRuleGroupEdges failed for ${bundleId}`,
        error
      );
    }
    return out;
  }

  /**
   * Upsert a global rule bundle and sync `bundle.hasRuleGroup` edges by diff (delete stale only, then upsert desired).
   * Avoids delete-all-then-recreate, which could leave the bundle with zero members if upsert failed after delete.
   * Only superusers should call this.
   */
  static async saveGlobalRuleBundle(
    client: CogniteClient,
    bundle: RuleBundle,
    options?: { allowRemoveAllMembers?: boolean }
  ): Promise<void> {
    // 1. Upsert the bundle node
    await withDmsLeafRetry("save global rule bundle node", () =>
      client.instances.upsert({
        items: [
          {
            instanceType: "node" as const,
            externalId: bundle.id,
            space: BLUEPRINT_SPACE,
            sources: [
              {
                source: {
                  type: "view" as const,
                  space: BLUEPRINT_RULE_BUNDLE_VIEW.space,
                  externalId: BLUEPRINT_RULE_BUNDLE_VIEW.externalId,
                  version: BLUEPRINT_RULE_BUNDLE_VIEW.version,
                },
                properties: toNodeUpsertProperties(
                  ruleBundleNodeProperties(bundle, { isGlobal: true })
                ),
              },
            ],
          },
        ],
      })
    );

    const desiredIds = new Set((bundle.ruleGroupIds ?? []).filter(Boolean));
    const existingEdges = await BlueprintDMSService.listGlobalBundleHasRuleGroupEdges(
      client,
      bundle.id
    );
    const existingGroupIds = new Set(existingEdges.map((e) => e.groupId));

    if (desiredIds.size === 0 && existingGroupIds.size > 0) {
      if (!options?.allowRemoveAllMembers) {
        log.error(
          "[BlueprintDMSService] saveGlobalRuleBundle: refusing to remove all member edges — payload has no ruleGroupIds but DMS has",
          existingGroupIds.size,
          "edges. Pass { allowRemoveAllMembers: true } from Rule Library when the user explicitly clears all groups, or call deleteGlobalRuleBundle to remove the bundle."
        );
        return;
      }
    }

    const staleEdges = existingEdges.filter((e) => !desiredIds.has(e.groupId));
    const deletePayload = staleEdges.map((e) => ({
      instanceType: "edge" as const,
      externalId: e.externalId,
      space: BLUEPRINT_SPACE,
    }));

    const chunkSize = 1000;
    for (let i = 0; i < deletePayload.length; i += chunkSize) {
      const chunk = deletePayload.slice(i, i + chunkSize);
      if (chunk.length === 0) continue;
      await withDmsLeafRetry(
        `delete stale bundle.hasRuleGroup edges (${Math.floor(i / chunkSize) + 1})`,
        () => client.instances.delete(chunk)
      );
    }

    const desiredList = [...desiredIds];
    for (let i = 0; i < desiredList.length; i += chunkSize) {
      const slice = desiredList.slice(i, i + chunkSize);
      await withDmsLeafRetry(
        `upsert bundle.hasRuleGroup edges (${Math.floor(i / chunkSize) + 1})`,
        () =>
          client.instances.upsert({
            items: slice.map((groupId) => ({
              instanceType: "edge" as const,
              externalId: `${bundle.id}_hasRuleGroup_${groupId}`,
              space: BLUEPRINT_SPACE,
              type: BUNDLE_HAS_RULE_GROUP_EDGE,
              startNode: { space: BLUEPRINT_SPACE, externalId: bundle.id },
              endNode: { space: BLUEPRINT_SPACE, externalId: groupId },
            })),
          })
      );
    }
  }

  /**
   * Delete a global rule bundle and all its bundle.hasRuleGroup edges from DMS.
   * Does not delete the member rule groups themselves.
   * Only superusers should call this.
   */
  static async deleteGlobalRuleBundle(client: CogniteClient, bundleId: string): Promise<void> {
    const edges = await BlueprintDMSService.listGlobalBundleHasRuleGroupEdges(client, bundleId);
    const edgeDeletes = edges.map((e) => ({
      instanceType: "edge" as const,
      externalId: e.externalId,
      space: BLUEPRINT_SPACE,
    }));
    const chunkSize = 1000;
    for (let i = 0; i < edgeDeletes.length; i += chunkSize) {
      const chunk = edgeDeletes.slice(i, i + chunkSize);
      if (chunk.length > 0) {
        await withDmsLeafRetry(
          `delete bundle.hasRuleGroup edges (${Math.floor(i / chunkSize) + 1})`,
          () => client.instances.delete(chunk)
        );
      }
    }
    await withDmsLeafRetry("delete global rule bundle node", () =>
      client.instances.delete([
        { instanceType: "node" as const, externalId: bundleId, space: BLUEPRINT_SPACE },
      ])
    );
  }

  /**
   * Fetch a single global rule group with its rules and colors (for the rule library expand view).
   * Resolves fill/stroke from linked BlueprintRuleOutput nodes (new model) or falls back to
   * legacy decodeBlueprintRuleVisuals decoding.
   * Returns null if the group is not found.
   */
  static async fetchGlobalRuleGroupFull(
    client: CogniteClient,
    groupId: string
  ): Promise<RuleGroup | null> {
    const [{ rulesByGroup, readOkByGroup }, groupNodeResult] = await Promise.all([
      readRules(client, [groupId]),
      (async () => {
        try {
          return await withDmsLeafRetry("fetch rule group node", () =>
            client.instances.retrieve({
              sources: [{ source: viewSource(BLUEPRINT_RULE_GROUP_VIEW) }],
              items: [
                { instanceType: "node" as const, externalId: groupId, space: BLUEPRINT_SPACE },
              ],
            })
          );
        } catch {
          return null;
        }
      })(),
    ]);

    if (!readOkByGroup.get(groupId)) {
      return null;
    }

    let groupName = groupId;
    let groupTags: string[] | undefined;
    const groupNode = groupNodeResult?.items?.[0];
    if (groupNode) {
      const gProps = extractInstanceProps<BlueprintRuleGroupInstance>(
        assertCDFNode(groupNode),
        BLUEPRINT_RULE_GROUP_VIEW
      );
      if (gProps.name) groupName = gProps.name;
      if (Array.isArray(gProps.tags)) groupTags = gProps.tags;
    }

    const rules = sortAndRenumberRules(rulesByGroup.get(groupId) ?? []).map((rule) => ({
      ...rule,
      propertyBinding: rule.propertyBinding ?? [],
    }));

    return {
      id: groupId,
      name: groupName,
      rules,
      isGlobal: true,
      ...(groupTags ? { tags: groupTags } : {}),
    };
  }

  /**
   * Fetch the member group IDs for a global bundle (for the rule library bundle expand view).
   */
  static async fetchBundleMemberGroupIds(
    client: CogniteClient,
    bundleId: string
  ): Promise<string[]> {
    const edges = await BlueprintDMSService.listGlobalBundleHasRuleGroupEdges(client, bundleId);
    const seen = new Set<string>();
    const groupIds: string[] = [];
    for (const e of edges) {
      if (!seen.has(e.groupId)) {
        seen.add(e.groupId);
        groupIds.push(e.groupId);
      }
    }
    return groupIds;
  }

  /**
   * The blueprint's comments (archived ones included) and the shape each is anchored to; only the
   * ones on `shapeIds` when given.
   */
  private async listCommentShapeRefs(
    blueprintId: string,
    view: ViewReference,
    shapeIds?: string[]
  ): Promise<CommentShapeRef[]> {
    const onBlueprint = {
      equals: {
        property: blueprintCommentViewPropertyPath("blueprint", view),
        value: { space: BLUEPRINT_SPACE, externalId: blueprintId },
      },
    };
    const filters: InstancesListFilter[] = [];
    if (shapeIds === undefined) {
      filters.push(onBlueprint);
    } else {
      for (let i = 0; i < shapeIds.length; i += 1000) {
        const values = shapeIds
          .slice(i, i + 1000)
          .map((externalId) => ({ space: BLUEPRINT_SPACE, externalId }));
        filters.push({
          and: [
            onBlueprint,
            { in: { property: blueprintCommentViewPropertyPath("shape", view), values } },
          ],
        });
      }
    }
    const refs: CommentShapeRef[] = [];
    for (const filter of filters) {
      const items = await paginateInstancesList((cursor) =>
        withDmsLeafRetry(`list BlueprintComment by blueprint (${blueprintId})`, () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [{ source: viewSource(view) }],
            filter,
            limit: 1000,
            cursor,
          })
        )
      );
      for (const item of items) {
        const node = assertCDFNode(item);
        const props = extractInstanceProps<BlueprintCommentInstance>(node, view);
        refs.push({
          space: node.space,
          externalId: node.externalId,
          shapeId: props.shape?.externalId ? String(props.shape.externalId) : null,
        });
      }
    }
    return refs;
  }

  /**
   * Writes recovery context onto existing comments. Best effort: a rejected sheet relation is
   * dropped and retried once; anything else is logged, never thrown.
   */
  private async writeCommentContext(
    view: ViewReference,
    stamps: Array<{ ref: DirectRelation; properties: Record<string, unknown> }>,
    label: string
  ): Promise<void> {
    if (stamps.length === 0) return;
    const upsert = async (withSheetFile: boolean) => {
      const items: InstancesUpsertItem[] = stamps.map(({ ref, properties }) => ({
        instanceType: "node",
        space: ref.space,
        externalId: ref.externalId,
        sources: [
          {
            source: viewSource(view),
            properties: toNodeUpsertProperties(
              withSheetFile ? properties : withoutSheetFile(properties)
            ),
          },
        ],
      }));
      const chunks: InstancesUpsertItem[][] = [];
      for (let i = 0; i < items.length; i += 1000) chunks.push(items.slice(i, i + 1000));
      await runWithPool(chunks, 2, (chunk) =>
        withDmsLeafRetry(`record BlueprintComment context (${label})`, () =>
          this.client.instances.upsert({
            items: chunk,
            // A sheet file that no longer exists must not be created as an empty node.
            autoCreateDirectRelations: false,
            replace: false,
          })
        )
      );
    };
    try {
      try {
        await upsert(true);
      } catch (error) {
        if (!isRejectedRequest(error) || !stamps.some((s) => s.properties.sheetFile)) throw error;
        await upsert(false);
      }
    } catch (error) {
      log.warn(`[BlueprintDMSService] Could not record comment context (${label})`, error);
    }
  }

  /**
   * Records the linked resource and sheet of every shape this save removes from the canvas on the
   * comments anchored to it. Removed means gone from the whole remembered tree, wherever it was
   * stored (standalone node or inline in a sheet wrapper), not "its node is about to be deleted":
   * a drawing that only moved between the two is still on the canvas and is not stamped.
   */
  private async recordRemovedShapesOnComments(
    blueprintExternalId: string,
    blueprint: BlueprintDefinition
  ): Promise<void> {
    const remembered = this.lastSavedOrnateShapesByBlueprintId.get(blueprintExternalId);
    if (!remembered) return;
    const stillThere = this.collectOrnateShapeIdsFromExport(blueprint.ornateShapes);
    for (const id of this.shapesToKeepByBlueprintId.get(blueprintExternalId) ?? []) {
      stillThere.add(id);
    }
    const shapeIds = [...this.collectOrnateShapeIdsFromExport(remembered)].filter(
      (id) => !stillThere.has(id)
    );
    if (shapeIds.length === 0) return;
    await this.stampCommentsOfShapes(blueprintExternalId, { shapeIds, shapes: remembered });
  }

  /** Same, for a save without a remembered tree: reads the CanvasShape nodes about to be deleted. */
  private async recordShapesBeingDeletedOnComments(
    blueprintExternalId: string,
    refsToDelete: DirectRelation[],
    currentShapes: OrnateExportShape[] | undefined
  ): Promise<void> {
    try {
      if (refsToDelete.length === 0) return;
      await this.stampCommentsOfShapes(
        blueprintExternalId,
        await this.readShapesBeingDeleted(refsToDelete, currentShapes)
      );
    } catch (error) {
      log.warn("[BlueprintDMSService] Could not record deleted shapes on their comments", error);
    }
  }

  private async stampCommentsOfShapes(
    blueprintExternalId: string,
    removed: { shapeIds: string[]; shapes: OrnateExportShape[] }
  ): Promise<void> {
    try {
      const view = BLUEPRINT_COMMENT_VIEW_V4;
      if (removed.shapeIds.length === 0) return;
      const comments = await this.listCommentShapeRefs(blueprintExternalId, view, removed.shapeIds);
      if (comments.length === 0) return;
      const anchors = resolveCommentAnchors(
        removed.shapes,
        comments.flatMap((c) => (c.shapeId ? [c.shapeId] : []))
      );
      const stamps = comments.flatMap((comment) => {
        const anchor = comment.shapeId ? anchors.get(comment.shapeId) : undefined;
        return hasCommentAnchor(anchor)
          ? [{ ref: comment, properties: commentContextProperties({ anchor }) }]
          : [];
      });
      await this.writeCommentContext(view, stamps, "deleted shapes");
    } catch (error) {
      log.warn("[BlueprintDMSService] Could not record deleted shapes on their comments", error);
    }
  }

  /** CanvasShape nodes a save is about to delete, as a shape tree (each one as a root). */
  private async readShapesBeingDeleted(
    refs: DirectRelation[],
    currentShapes: OrnateExportShape[] | undefined
  ): Promise<{ shapeIds: string[]; shapes: OrnateExportShape[] }> {
    if (refs.length === 0) return { shapeIds: [], shapes: [] };
    // DMS retrieves at most 1000 instances per call.
    const RETRIEVE_CHUNK = 1000;
    const nodes: unknown[] = [];
    for (let i = 0; i < refs.length; i += RETRIEVE_CHUNK) {
      const chunk = refs.slice(i, i + RETRIEVE_CHUNK);
      const response = await withDmsLeafRetry("retrieve deleted canvas shapes (comments)", () =>
        this.client.instances.retrieve({
          sources: [{ source: viewSource(CANVAS_SHAPE_VIEW) }],
          items: chunk.map((ref) => ({ ...ref, instanceType: "node" as const })),
        })
      );
      nodes.push(...(response.items ?? []));
    }
    const deleted = nodes.map((node) => ({
      ...extractInstanceProps<CanvasShapeInstance>(assertCDFNode(node), CANVAS_SHAPE_VIEW),
      parentShapeId: undefined,
    }));
    const tree = this.reconstructShapeTree(deleted, []);
    return {
      shapeIds: [...this.collectOrnateShapeIdsFromExport(tree)],
      shapes: [...tree, ...(currentShapes ?? [])],
    };
  }

  /**
   * A permanently deleted blueprint keeps its comments, stamped with `archivedAt`, the blueprint
   * name and each comment's shape link and sheet (read before the shapes are deleted). Without
   * BlueprintComment v4 they are kept unstamped. Never throws.
   */
  private async archiveCommentsOfDeletedBlueprint(
    blueprintId: string,
    blueprintProps: DigitalBlueprintInstance
  ): Promise<void> {
    try {
      const view = BLUEPRINT_COMMENT_VIEW_V4;
      const comments = await this.listCommentShapeRefs(blueprintId, view);
      if (comments.length === 0) return;
      const shapeIds = comments.flatMap((c) => (c.shapeId ? [c.shapeId] : []));
      const anchors =
        shapeIds.length > 0
          ? await this.loadCommentAnchorsFromDms(blueprintId, blueprintProps, shapeIds)
          : new Map<string, CommentAnchor>();
      const archivedAt = new Date().toISOString();
      const blueprintName = blueprintProps.name || "Untitled Blueprint";
      await this.writeCommentContext(
        view,
        comments.map((comment) => ({
          ref: comment,
          properties: commentContextProperties({
            anchor: comment.shapeId ? anchors.get(comment.shapeId) : undefined,
            blueprintName,
            archivedAt,
          }),
        })),
        "deleted blueprint"
      );
    } catch (error) {
      log.warn(
        "[BlueprintDMSService] Could not archive the comments of a deleted blueprint",
        error
      );
    }
  }

  private async loadCommentAnchorsFromDms(
    blueprintId: string,
    blueprintProps: DigitalBlueprintInstance,
    shapeIds: string[]
  ): Promise<Map<string, CommentAnchor>> {
    try {
      const [shapes, backgroundFiles] = await Promise.all([
        this.loadCanvasShapesForBlueprint(blueprintId, blueprintProps.shapes || []),
        this.loadBackgroundFiles(blueprintProps.backgroundFiles || []),
      ]);
      return resolveCommentAnchors(this.reconstructShapeTree(shapes, backgroundFiles), shapeIds);
    } catch (error) {
      log.warn("[BlueprintDMSService] Could not read shapes for comment context", error);
      return new Map();
    }
  }

  private async loadBlueprintReferenceForAccessCheck(
    blueprintExternalId: string,
    options?: { refuseArchived?: boolean }
  ): Promise<BlueprintReference> {
    const blueprintResponse = await withDmsLeafRetry(
      "retrieve DigitalBlueprint node (comment access)",
      () =>
        this.client.instances.retrieve({
          sources: [
            {
              source: {
                type: "view",
                space: DIGITAL_BLUEPRINT_VIEW.space,
                externalId: DIGITAL_BLUEPRINT_VIEW.externalId,
                version: DIGITAL_BLUEPRINT_VIEW.version,
              },
            },
          ],
          items: [
            {
              externalId: blueprintExternalId,
              space: BLUEPRINT_SPACE,
              instanceType: "node",
            },
          ],
        })
    );
    if (!blueprintResponse.items?.length) {
      throw new Error("Blueprint not found");
    }
    const blueprintNode = assertCDFNode(blueprintResponse.items[0]);
    const blueprintProps = extractInstanceProps<DigitalBlueprintInstance>(
      blueprintNode,
      DIGITAL_BLUEPRINT_VIEW
    );
    if (options?.refuseArchived && blueprintProps.isArchived === true) {
      throw new BlueprintArchivedSaveError();
    }
    const [accessRights, createdByUser] = await Promise.all([
      this.loadAccessRights(blueprintProps.accessRights || []),
      blueprintProps.createdBy
        ? this.fetchUser(blueprintProps.createdBy.externalId)
        : Promise.resolve(undefined),
    ]);
    return this.buildReferenceForCanvasData(blueprintProps, accessRights, createdByUser);
  }

  /** `null` for unreadable nodes and for comments kept from a permanently deleted blueprint. */
  private parseCommentNode(node: CDFNode, view: ViewReference): BlueprintComment | null {
    try {
      const n = node as { externalId?: string; space?: string };
      const p = extractInstanceProps<BlueprintCommentInstance>(assertCDFNode(node), view);
      if (p.archivedAt != null) return null;
      const externalId = p.externalId ?? n.externalId;
      if (!externalId || typeof externalId !== "string") return null;
      const blueprintRelation = p.blueprint as DirectRelation | undefined;
      const shapeRelation = p.shape as DirectRelation | undefined;
      const parentRelation = p.parentComment as DirectRelation | undefined;
      const rawParent = parentRelation?.externalId;
      const parent =
        rawParent === undefined || rawParent === null || rawParent === ""
          ? null
          : String(rawParent);
      let createdAt = "";
      if (typeof p.createdAt === "string") {
        createdAt = p.createdAt;
      } else if (p.createdAt instanceof Date) {
        createdAt = p.createdAt.toISOString();
      } else if (p.createdAt != null) {
        createdAt = new Date(p.createdAt as number).toISOString();
      }
      const mentioned = Array.isArray(p.mentionedEmails)
        ? p.mentionedEmails.map((x) => String(x))
        : [];
      const shapeExt = shapeRelation?.externalId;
      const sheetFile = p.sheetFile as DirectRelation | undefined;
      return {
        externalId,
        blueprintExternalId: blueprintRelation?.externalId ?? "",
        shapeId:
          shapeExt !== undefined && shapeExt !== null && String(shapeExt).trim() !== ""
            ? String(shapeExt)
            : null,
        parentCommentExternalId: parent,
        text: String(p.text ?? ""),
        authorEmail: String(p.authorEmail ?? ""),
        createdAt,
        mentionedEmails: mentioned,
        resolved: Boolean(p.resolved),
        ...(p.linkedResourceExternalId
          ? {
              linkedResourceExternalId: p.linkedResourceExternalId,
              ...(p.linkedResourceSpace ? { linkedResourceSpace: p.linkedResourceSpace } : {}),
              ...(p.linkedResourceType ? { linkedResourceType: p.linkedResourceType } : {}),
            }
          : {}),
        ...(p.blueprintName ? { blueprintName: p.blueprintName } : {}),
        ...(sheetFile?.space && sheetFile.externalId
          ? { sheetFile: { space: sheetFile.space, externalId: sheetFile.externalId } }
          : {}),
      };
    } catch {
      return null;
    }
  }

  /**
   * Non-resolved root comments for bubble badges (cursor-paginated, capped).
   */
  async loadNonResolvedRootCommentsForBlueprint(
    blueprintExternalId: string
  ): Promise<BlueprintComment[]> {
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    const roots: BlueprintComment[] = [];
    let cursor: string | undefined;
    const filter = {
      and: [
        {
          equals: {
            property: blueprintCommentViewPropertyPath("blueprint", view),
            value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
          },
        },
        {
          equals: {
            property: blueprintCommentViewPropertyPath("resolved", view),
            value: false,
          },
        },
      ],
    };
    const sort = [
      {
        property: blueprintCommentViewPropertyPath("createdAt", view),
        direction: "ascending" as const,
      },
    ];

    while (roots.length < 200) {
      const page = await withDmsLeafRetry(
        `list BlueprintComment roots (${blueprintExternalId})`,
        () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [{ source: viewSource(view) }],
            filter,
            sort,
            limit: Math.min(250, 200 - roots.length + 50),
            cursor,
          })
      );

      for (const item of page.items ?? []) {
        const c = this.parseCommentNode(assertCDFNode(item), view);
        if (!c) continue;
        if (c.resolved || c.parentCommentExternalId) continue;
        roots.push(c);
        if (roots.length >= 200) break;
      }

      cursor = page.nextCursor ?? undefined;
      if (!cursor || (page.items?.length ?? 0) === 0) break;
    }

    const byShape = new Map<string, BlueprintComment[]>();
    for (const r of roots) {
      const key = r.shapeId ?? BLUEPRINT_LEVEL_COMMENT_MAP_KEY;
      const list = byShape.get(key) ?? [];
      list.push(r);
      byShape.set(key, list);
    }
    const capped: BlueprintComment[] = [];
    for (const [, list] of byShape) {
      const sorted = [...list].sort(
        (a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime()
      );
      capped.push(...sorted.slice(0, 20));
    }
    return capped.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
  }

  /** Full thread for blueprint-level comments (no shape relation). */
  private async loadCommentsForBlueprintLevel(
    blueprintExternalId: string
  ): Promise<BlueprintComment[]> {
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    const out: BlueprintComment[] = [];
    let cursor: string | undefined;
    const shapePath = blueprintCommentViewPropertyPath("shape", view);
    const filter = {
      and: [
        {
          equals: {
            property: blueprintCommentViewPropertyPath("blueprint", view),
            value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
          },
        },
        {
          not: {
            exists: {
              property: shapePath,
            },
          },
        },
      ],
    };
    const sort = [
      {
        property: blueprintCommentViewPropertyPath("createdAt", view),
        direction: "ascending" as const,
      },
    ];

    do {
      const page = await withDmsLeafRetry(
        `list BlueprintComment blueprint-level (${blueprintExternalId})`,
        () =>
          this.client.instances.list({
            instanceType: "node",
            sources: [{ source: viewSource(view) }],
            filter,
            sort,
            limit: 500,
            cursor,
          })
      );
      for (const item of page.items ?? []) {
        const c = this.parseCommentNode(assertCDFNode(item), view);
        if (c) out.push(c);
      }
      cursor = page.nextCursor ?? undefined;
    } while (cursor);

    return out.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
  }

  /** Full thread for one shape (roots + replies, includes resolved); pass null shapeId for blueprint-level thread. */
  async loadCommentsForShape(
    blueprintExternalId: string,
    shapeId: string | null
  ): Promise<BlueprintComment[]> {
    if (shapeId == null || shapeId === "") {
      return this.loadCommentsForBlueprintLevel(blueprintExternalId);
    }
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    const out: BlueprintComment[] = [];
    let cursor: string | undefined;
    const filter = {
      and: [
        {
          equals: {
            property: blueprintCommentViewPropertyPath("blueprint", view),
            value: { space: BLUEPRINT_SPACE, externalId: blueprintExternalId },
          },
        },
        {
          equals: {
            property: blueprintCommentViewPropertyPath("shape", view),
            value: { space: BLUEPRINT_SPACE, externalId: shapeId },
          },
        },
      ],
    };
    const sort = [
      {
        property: blueprintCommentViewPropertyPath("createdAt", view),
        direction: "ascending" as const,
      },
    ];

    do {
      const page = await withDmsLeafRetry(`list BlueprintComment shape (${shapeId})`, () =>
        this.client.instances.list({
          instanceType: "node",
          sources: [{ source: viewSource(view) }],
          filter,
          sort,
          limit: 500,
          cursor,
        })
      );
      for (const item of page.items ?? []) {
        const c = this.parseCommentNode(assertCDFNode(item), view);
        if (c) out.push(c);
      }
      cursor = page.nextCursor ?? undefined;
    } while (cursor);

    return out.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
  }

  async saveBlueprintComment(input: SaveBlueprintCommentInput): Promise<string> {
    const ref = await this.loadBlueprintReferenceForAccessCheck(input.blueprintExternalId, {
      refuseArchived: true,
    });
    if (!canCommentWithAccess(this.getAccessRights(ref))) {
      throw new Error("You do not have access to comment on this blueprint");
    }
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    const externalId = `comment-${uuid()}`;
    const createdAt = new Date().toISOString();
    const hasShape = input.shapeId != null && input.shapeId !== "";
    const properties = {
      blueprint: {
        space: BLUEPRINT_SPACE,
        externalId: input.blueprintExternalId,
      },
      ...(hasShape
        ? {
            shape: { space: BLUEPRINT_SPACE, externalId: input.shapeId as string },
          }
        : {}),
      ...(input.parentCommentExternalId
        ? {
            parentComment: {
              space: BLUEPRINT_SPACE,
              externalId: input.parentCommentExternalId,
            },
          }
        : {}),
      text: input.text,
      authorEmail: input.authorEmail,
      createdAt,
      mentionedEmails: input.mentionedEmails.length ? input.mentionedEmails : [],
      resolved: false,
    };
    const context = commentContextProperties({
      anchor: hasShape ? input.anchor : undefined,
      blueprintName: ref.name,
    });
    await withDmsLeafRetry("upsert BlueprintComment", () =>
      this.client.instances.upsert({
        items: [
          {
            instanceType: "node",
            space: BLUEPRINT_SPACE,
            externalId,
            sources: [
              {
                source: viewSource(view),
                properties: toNodeUpsertProperties({ ...properties, ...context }),
              },
            ],
          },
        ],
      })
    );
    return externalId;
  }

  async resolveBlueprintCommentRoot(commentExternalId: string): Promise<void> {
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    await withDmsLeafRetry("resolve BlueprintComment", () =>
      this.client.instances.upsert({
        items: [
          {
            instanceType: "node",
            space: BLUEPRINT_SPACE,
            externalId: commentExternalId,
            sources: [
              {
                source: viewSource(view),
                properties: {
                  resolved: true,
                },
              },
            ],
          },
        ],
        replace: false,
      })
    );
  }

  async loadRecentCommentsForBlueprints(
    blueprintExternalIds: string[],
    since: Date
  ): Promise<BlueprintComment[]> {
    if (blueprintExternalIds.length === 0) return [];
    const view = BLUEPRINT_COMMENT_VIEW_V4;
    const filter = {
      and: [
        {
          in: {
            property: blueprintCommentViewPropertyPath("blueprint", view),
            values: blueprintExternalIds.map((id) => ({
              space: BLUEPRINT_SPACE,
              externalId: id,
            })),
          },
        },
        {
          range: {
            property: blueprintCommentViewPropertyPath("createdAt", view),
            gte: since.toISOString(),
          },
        },
      ],
    };
    const sort = [
      {
        property: blueprintCommentViewPropertyPath("createdAt", view),
        direction: "descending" as const,
      },
    ];

    const res = await withDmsLeafRetry("list BlueprintComment activity feed", () =>
      this.client.instances.list({
        instanceType: "node",
        sources: [{ source: viewSource(view) }],
        filter,
        sort,
        limit: 50,
      })
    );

    const comments: BlueprintComment[] = [];
    for (const item of res.items ?? []) {
      const c = this.parseCommentNode(assertCDFNode(item), view);
      if (c) comments.push(c);
    }
    return comments;
  }
}

const _blueprintDmsInterfaceCheck: IBlueprintDMSServiceStatic = BlueprintDMSService;
void _blueprintDmsInterfaceCheck;

/** Decode CDF file content into a UTF-8 string. */
export async function decodeFileContent(content: unknown): Promise<string> {
  if (typeof content === "string") {
    return content;
  }
  if (content instanceof ArrayBuffer) {
    return new TextDecoder("utf-8").decode(new Uint8Array(content));
  }
  if (typeof Uint8Array !== "undefined" && content instanceof Uint8Array) {
    return new TextDecoder("utf-8").decode(content);
  }
  if (typeof Blob !== "undefined" && content instanceof Blob) {
    return await content.text();
  }
  if (typeof Buffer !== "undefined" && Buffer.isBuffer(content)) {
    return (content as Buffer).toString("utf-8");
  }
  return "";
}

export default BlueprintDMSService;
