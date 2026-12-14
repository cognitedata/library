import type { OrnateExport, OrnateShapeConfig } from "@/ornate";
import type { BackgroundFileInstance } from "@/utils/cdf/blueprint-types";
import type { IdEither } from "@cognite/sdk";

// https://github.com/MattBoatman/i18next-pseudo/issues/6
declare module "i18next-pseudo";
type RequireOnlyOne<T, Keys extends keyof T = keyof T> = Pick<T, Exclude<keyof T, Keys>> &
  {
    [K in Keys]-?: Required<Pick<T, K>> & Partial<Record<Exclude<Keys, K>, undefined>>;
  }[Keys];

export type User = {
  uid?: string;
  email?: string;
  cdfUserExternalId?: string; // Reference to CDF_User node in cdf_apps_shared
  role: "viewer" | "editor" | "superuser";
};

export type Document = {
  id: string;
  cdfFileReference?: {
    type: "PDF" | "IMAGE";
    id?: number;
    externalId?: string;
  };
};

export type TimeSeriesTag = {
  id: string;
  timeSeriesReference: IdEither;
  tagPosition: {
    x: number;
    y: number;
  };
  pointerPosition: {
    x: number;
    y: number;
  };
  color: string;
  sticky?: boolean;
  link?: {
    URL?: string;
  };
  linkUrl?: string; // New: direct URL field (replaces link.URL)
  comment?: string;
  // FDM reference fields for Canvas compatibility
  linkedResourceSpace?: string;
  linkedResourceViewSpace?: string;
  linkedResourceViewExternalId?: string;
  linkedResourceViewVersion?: string;
};

export type BlueprintReference = {
  id?: number;
  externalId: string;
  name: string;
  lastOpened: number;
  createdBy: User;
  accessRights?: AccessRight[];
  accessType?: AccessType;
  /** Mirrors DMS visibility when listing / resolving access (legacy paths used accessType) */
  visibility?: AccessType;
  size?: number; // File size in bytes
  /** Canvas shapes DMS refused in the save that returned this; everything else was saved. */
  rejectedShapes?: { ornateShapeId: string; message: string }[];
  /** In Recently deleted: restorable until it is deleted permanently. */
  isArchived?: boolean;
  /** When it was deleted (the root node's last update; nothing writes it after Delete). */
  deletedAt?: number;
  /** Who deleted it (the root node's `updatedBy`). */
  deletedBy?: User;
};
export type NonPDFFile = {
  x: number;
  y: number;
  fileId: number;
  fileExternalId: string;
  pageNumber?: number; // Current page for multi-page files
};

export type PropertyBinding = {
  space: string;
  view: string;
  version: string;
  property: string;
  extractor: ShapeAttribute["extractor"];
  subExtractor?: string;
  // Relation-based rule fields (optional for backwards compatibility)
  relationType?: "reverse_direct";
  relationView?: { space: string; externalId: string; version: string };
  relationLinkProperty?: string;
  relationFilterBindings?: PropertyBinding[];
  /** Filter condition for ANY/ALL aggregations, e.g. `status == "Overdue"` */
  relationFilterCondition?: string;
};

export type RuleOutput = {
  allRulesOutput?: RuleOutput[];
  id?: string;
  fill?: string;
  stroke?: string;
  strokeWidth?: number;
  /** Konva node opacity when fill alpha is decomposed (e.g. timeseries tag rects). */
  opacity?: number;
  /** Label / overlay text when persisted to BlueprintRuleOutput */
  text?: string;
  /** CSS gradient string when persisted to BlueprintRuleOutput */
  gradient?: string;
  expression?: string;
  error?: string;
  colorScale?: string[];
  colorDomain?: number[];
  gradientMin?: number;
  gradientMax?: number;
  /** Copied from evaluated `Rule.metadata` when the rule fires (e.g. basis, documentReference). */
  metadata?: Record<string, string>;
  /** Error from relation query (e.g. view not found, access denied) */
  relationError?: {
    message: string;
    view: string;
    linkProperty: string;
  };
  /** Relation instance count for badge overlay (independent of rule fill firing). */
  relationCount?: number;
};
export type Rule<T> = {
  id: string;
  type: string;
  /** User-friendly label; persisted on DMS `BlueprintRule.name` when set. */
  name?: string;
  /** Display/evaluation order within the group; persisted on DMS `BlueprintRule.priority` when set. */
  priority?: number;
  /** When false, the rule is skipped in evaluation. View state of the user: never saved (see rule-toggle-storage.ts). */
  enabled?: boolean;
  expression: string;
  gradient?: string;
  output: T;
  propertyBinding?: PropertyBinding[];
  /** Enriched metadata from spreadsheet rows (e.g. basis, documentReference, description, component) */
  metadata?: Record<string, string>;
};

export type RuleGroup = {
  id: string;
  name: string;
  rules: Rule<RuleOutput>[];
  /** When false, the group is excluded from evaluation. View state of the user: never saved (see rule-toggle-storage.ts). */
  enabled?: boolean;
  /** Lower numbers evaluate / display first when overlapping */
  displayOrder?: number;
  /** When true, other blueprints can link this group via the rule library (BlueprintRuleGroup.isGlobal) */
  isGlobal?: boolean;
  /** Free-form labels. Used to store associated timeseries externalIds for library-based TS filtering. */
  tags?: string[];
};

/** Category of rule groups (e.g. corrosion, safety); persisted as BlueprintRuleBundle + edges */
export type RuleBundle = {
  id: string;
  name: string;
  description?: string;
  /** Rule group ids belonging to this bundle (bundle.hasRuleGroup edges) */
  ruleGroupIds: string[];
  /** When true, toggling the bundle can cascade to member groups in the UI */
  bulkApply?: boolean;
  /** When false, the bundle is switched off. View state of the user: never saved (see rule-toggle-storage.ts). */
  enabled?: boolean;
  displayOrder?: number;
  /** When true, other blueprints can link this bundle via the rule library (BlueprintRuleBundle.isGlobal) */
  isGlobal?: boolean;
  /** Free-form labels (BlueprintRuleBundle.tags); read and written with the bundle. */
  tags?: string[];
};

export type AccessRightType = "NONE" | "READ" | "WRITE";
export type AccessRight = {
  email: string;
  access: AccessRightType;
  userExternalId?: string; // Reference to CDF_User node
  /** Display name from CDF_User when available (mentions UI). */
  name?: string;
};
export type AccessType = "PRIVATE" | "PROTECTED" | "PUBLIC";

/** Canvas shape comment thread (DMS BlueprintComment) */
export type BlueprintComment = {
  externalId: string;
  blueprintExternalId: string;
  /** Canvas shape id, or null for blueprint-level comments (no shape relation in DMS). */
  shapeId: string | null;
  parentCommentExternalId: string | null;
  text: string;
  authorEmail: string;
  createdAt: string;
  mentionedEmails: string[];
  resolved: boolean;
  /** Read through BlueprintComment v4 only (data model v9 or later). */
  linkedResourceExternalId?: string;
  linkedResourceSpace?: string;
  linkedResourceType?: "asset" | "timeseries";
  blueprintName?: string;
  sheetFile?: { space: string; externalId: string };
};

export type BlueprintDefinition = {
  id?: string;
  externalId: string;
  name: string;
  description?: string;
  tags?: string[];
  aliases?: string[];
  createdBy: User;
  updatedBy?: User;
  lastOpened: number;
  visibility?: "PUBLIC" | "PRIVATE" | "PROTECTED"; // Replaces accessType
  isArchived?: boolean;
  nonPDFFiles: NonPDFFile[];
  /** Populated when loading from DMS; used by Send to Canvas for correct file container dimensions */
  backgroundFilesData?: BackgroundFileInstance[];
  ornateShapes: OrnateExport;
  timeSeriesTags: TimeSeriesTag[];
  drawings?: Drawing[];
  ruleGroups?: RuleGroup[];
  /** Optional rule bundles (blueprint.hasRuleBundle + bundle.hasRuleGroup) */
  ruleBundles?: RuleBundle[];
  /** Shape ornate id → rule group ids (DMS persists via shape.hasRuleGroup edges) */
  shapeRuleGroups?: Record<string, string[]>;
  accessRights?: AccessRight[];
  accessType?: AccessType; // Deprecated, use visibility
  defaultStyleAttributesByOrnateShapeId?: Record<
    string,
    { fill?: string; stroke?: string; text?: string }
  >;
  /** Legacy migration payloads (Send to Canvas / old saves) */
  shapesData?: unknown[];
  smartTagsData?: unknown[];
};
