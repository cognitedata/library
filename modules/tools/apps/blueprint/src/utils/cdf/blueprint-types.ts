/**
 * Type definitions for Blueprint Data Model instances
 *
 * These types represent the properties available in the blueprint DMS views.
 * Schema version: v1
 * Space: sp_blueprint_datamodel
 */

/**
 * Direct relation reference structure
 */
export interface DirectRelation {
  space: string;
  externalId: string;
}

/** DMS node / instance reference (space + externalId); same shape as {@link DirectRelation}. */
export type DmsInstanceRef = DirectRelation;

/** DMS view reference including semantic version. */
export type DmsViewRef = {
  space: string;
  externalId: string;
  version: string;
};

/**
 * DigitalBlueprint instance from DMS
 * Implements: CogniteDescribable (cdf_cdm) + Creatable (cdf_apps_shared)
 */
export interface DigitalBlueprintInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  // From CogniteDescribable (cdf_cdm v1)
  name?: string;
  description?: string;
  tags?: string[];
  aliases?: string[];

  // From Creatable (cdf_apps_shared v1)
  visibility?: "PUBLIC" | "PRIVATE" | "PROTECTED";
  createdBy?: DirectRelation; // Direct relation to CDF_User
  updatedBy?: DirectRelation; // Direct relation to CDF_User
  isArchived?: boolean;

  // Custom properties (sp_blueprint_datamodel)
  lastOpened: string; // ISO timestamp, non-nullable
  smartTags?: DirectRelation[]; // Direct relation list to SmartTag
  backgroundFiles?: DirectRelation[]; // Direct relation list to BackgroundFile
  shapes?: DirectRelation[]; // Direct relation list to CanvasShape
  accessRights?: DirectRelation[]; // Direct relation list to AccessRight
  /** @deprecated Prefer shape.hasRuleGroup edges; may still exist on older instances */
  shapeRuleSets?: string | Record<string, string[]>;
}

/**
 * BackgroundFile instance from DMS
 * Represents a CogniteFile positioned on the canvas with full FDM reference
 */
export interface BackgroundFileInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  // Required fields
  fileExternalId: string; // ExternalId of the CogniteFile instance
  instanceSpace: string; // Space where the CogniteFile lives
  x: number;
  y: number;
  width: number;
  height: number;

  // Optional fields
  fileType?: "PDF" | "IMAGE";
  viewSpace?: string; // Typically 'cdf_cdm'
  viewExternalId?: string; // Typically 'CogniteFile'
  viewVersion?: string; // Typically 'v1'
  pageNumber?: number; // Current page for multi-page PDFs (defaults to 1 if null)
}

/**
 * CanvasShape instance from DMS
 * Individual shape on the canvas (replaces staticGeometry JSON blob)
 */
export interface CanvasShapeInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  // Required fields
  shapeType:
    | "LINE"
    | "RECT"
    | "CIRCLE"
    | "TEXT"
    | "PATH"
    | "GROUP"
    | "FILE_URL"
    | "IMAGE"
    | "ELLIPSE";
  x: number;
  y: number;

  // Optional fields with defaults
  className?: string; // Konva class name
  width?: number;
  height?: number;
  rotation?: number; // default 0
  scaleX?: number; // default 1.0
  scaleY?: number; // default 1.0
  fill?: string;
  stroke?: string;
  strokeWidth?: number;
  text?: string;
  zIndex?: number; // default 0
  containerId?: string; // BackgroundFile externalId for PDF overlay
  parentShapeId?: string; // Parent GROUP shape externalId for flattened children
  blueprint?: DirectRelation; // Back-reference to the parent DigitalBlueprint
  fileReference?: DirectRelation; // Direct relation to BackgroundFile for FILE_URL shapes
  defaultFill?: string; // Default before rule evaluation
  defaultStroke?: string;
  defaultText?: string;
  /** JSON: ornate-specific (pathData, radius, points, children, attrs, etc.) */
  shapeConfig?: Record<string, unknown>;
  /** Direct relation list to CanvasShapeAttribute instances */
  attributes?: DirectRelation[];
  pageNumber?: number; // Page number for multi-page PDFs (null for non-PDF shapes)
  /** Promoted from shapeConfig.attrs for DMS filters (Phase 1). */
  coreAssetExternalId?: string;
  coreTimeseriesExternalId?: string;
  /** Konva attrs.name (e.g. drawing, FILE_URL). */
  attrsName?: string;
}

/**
 * CanvasShapeAttribute instance — persisted rule binding for a shape (sidebar Attributes).
 */
export interface CanvasShapeAttributeInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  clientAttributeId: string;
  name: string;
  attributeType: string;
  resourceExternalId: string;
  resourceSpace?: string;
  extractor: string;
  subExtractor?: string;
  url?: string;
  sortOrder?: number;
  canvasShape?: DirectRelation;
}

/**
 * SmartTag instance from DMS
 * Interactive tag linking to CDF resources with full FDM reference
 */
export interface SmartTagInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  // Required fields
  linkedResourceExternalId: string;
  linkedResourceSpace: string;
  linkedResourceType: "ASSET" | "TIMESERIES";
  positionX: number;
  positionY: number;
  pointerX: number;
  pointerY: number;

  // Optional fields
  label?: string;
  linkedResourceViewSpace?: string;
  linkedResourceViewExternalId?: string;
  linkedResourceViewVersion?: string;
  color?: string;
  sticky?: boolean; // default false
  comment?: string;
  linkUrl?: string; // Replaces link.URL JSON
  rule?: DirectRelation; // Direct relation to CogniteRule
  activeRuleOutput?: DirectRelation; // Direct relation to CogniteRuleOutput
}

/**
 * AccessRight instance from DMS
 * Per-user access permission
 */
export interface AccessRightInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  user: DirectRelation; // Direct relation to CDF_User, non-nullable
  accessLevel: "NONE" | "READ" | "WRITE"; // non-nullable
}

/**
 * AppSettings instance from sp_blueprint_datamodel
 * Singleton configuration for the Blueprint app
 */
export interface AppSettingsInstance {
  externalId: string;
  space: string;

  assetViewSpace?: string;
  assetViewExternalId?: string;
  assetViewVersion?: string;
  timeSeriesViewSpace?: string;
  timeSeriesViewExternalId?: string;
  timeSeriesViewVersion?: string;
  fileViewSpace?: string;
  fileViewExternalId?: string;
  fileViewVersion?: string;
  /** Ordered file view property keys for the file inspector (global). */
  fileInspectorFields?: string[];
  /** Ordered asset view property keys for pinned asset cards (global). */
  assetCardFields?: string[];
}

/**
 * BlueprintUser instance from sp_blueprint_datamodel
 * Implements CDF_User from cdf_apps_shared
 */
export interface BlueprintUserInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  email: string; // Non-nullable in our schema
  name?: string;
  preferences?: Record<string, unknown>; // JSON
}

/**
 * CDF_User instance from cdf_apps_shared
 * Note: BlueprintUser implements this interface
 */
export interface CDFUserInstance extends Record<string, unknown> {
  externalId: string;
  space: string;

  email?: string;
  name?: string;
  preferences?: Record<string, unknown>; // JSON
}

/** Legacy BlueprintRuleSet container (read-only migration path) */
export interface BlueprintRuleSetInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  name?: string;
  createdBy?: string;
}

/** BlueprintRuleGroup container */
export interface BlueprintRuleGroupInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  name?: string;
  createdBy?: string;
  isGlobal?: boolean;
  tags?: string[];
}

/** Typed rule output (BlueprintRuleOutput view) */
export interface BlueprintRuleOutputInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  fill?: string;
  stroke?: string;
  strokeWidth?: number;
  text?: string;
  gradient?: string;
  colorScale?: string[];
  colorDomain?: number[];
  gradientMin?: number;
  gradientMax?: number;
}

/** Property binding row (BlueprintRuleBinding view) */
export interface BlueprintRuleBindingInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  rule?: DirectRelation;
  viewSpace: string;
  viewExternalId: string;
  viewVersion: string;
  property: string;
  extractor: string;
  subExtractor?: string;
  sortOrder?: number;
}

/** Per-blueprint rule group toggle / ordering */
export interface BlueprintRuleGroupConfigInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  blueprint?: DirectRelation;
  ruleGroup?: DirectRelation;
  enabled?: boolean;
  displayOrder?: number;
}

/** Global-ish rule bundle node */
export interface BlueprintRuleBundleInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  name?: string;
  description?: string;
  createdBy?: string;
  isGlobal?: boolean;
  tags?: string[];
  bulkApply?: boolean;
}

/** Per-blueprint rule bundle toggle / ordering */
export interface BlueprintRuleBundleConfigInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  blueprint?: DirectRelation;
  ruleBundle?: DirectRelation;
  enabled?: boolean;
  displayOrder?: number;
}

/**
 * BlueprintRule instance from sp_blueprint_datamodel
 */
export interface BlueprintRuleInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  name?: string;
  expression: string;
  priority?: number;
  createdBy?: string;
  /** Legacy parent rule set */
  ruleSet?: DirectRelation;
  /** Parent rule group (new model) */
  ruleGroup?: DirectRelation;
  ruleType?: string;
  gradient?: string;
  /** Serialized RuleOutput (legacy migration) */
  output?: Record<string, unknown>;
  /** Direct relation to BlueprintRuleOutput (new model) */
  outputTyped?: DirectRelation;
  /** Enriched metadata from spreadsheet import */
  metadata?: Record<string, string>;
}

/**
 * CogniteRuleSet instance from cdf_apps_shared
 */
export interface CogniteRuleSetInstance {
  externalId: string;
  space: string;

  name?: string;
  description?: string;
  createdBy?: DirectRelation; // CDF_User
  isEnabled?: boolean;
  priority?: number;
}

/**
 * CogniteRule instance from cdf_apps_shared
 */
export interface CogniteRuleInstance {
  externalId: string;
  space: string;

  name?: string;
  description?: string;
  createdBy?: DirectRelation; // CDF_User
  expression?: string; // Filtrex expression
  isEnabled?: boolean;
  priority?: number;
}

/**
 * CogniteRuleOutput instance from cdf_apps_shared
 */
export interface CogniteRuleOutputInstance {
  externalId: string;
  space: string;

  type?: "canvasAnnotation" | "color";
  targetId?: string;
  fill?: string;
  outline?: string;
  text?: string;
}

/**
 * CogniteResourceAttribute instance from cdf_apps_shared
 */
export interface CogniteResourceAttributeInstance {
  externalId: string;
  space: string;

  name?: string;
  resourceType?: "timeSeries" | "asset" | "fdmInstance";
  resourceExternalId?: string;
  extractor?: "property" | "latestValue";
  subExtractor?: string;
}

/**
 * CogniteAssignedRuleTarget instance from cdf_apps_shared
 */
export interface CogniteAssignedRuleTargetInstance {
  externalId: string;
  space: string;

  targetId?: string;
}

/**
 * Extended DigitalBlueprintInstance with relationships loaded
 * This is what gets returned by the load() method
 */
export interface DigitalBlueprintWithRelations extends DigitalBlueprintInstance {
  // Child nodes loaded via direct relations
  smartTagsData?: SmartTagInstance[];
  backgroundFilesData?: BackgroundFileInstance[];
  shapesData?: CanvasShapeInstance[];
  accessRightsData?: AccessRightInstance[];

  // Rule sets loaded via edge traversal
  ruleSetsData?: CogniteRuleSetInstance[];
}

/**
 * Helper type for creating new blueprint instances
 */
export type CreateDigitalBlueprintInput = Omit<DigitalBlueprintInstance, "space">;

/**
 * Helper type for creating new smart tag instances
 */
export type CreateSmartTagInput = Omit<SmartTagInstance, "space">;

/**
 * Helper type for creating new background file instances
 */
export type CreateBackgroundFileInput = Omit<BackgroundFileInstance, "space">;

/**
 * Helper type for creating new canvas shape instances
 */
export type CreateCanvasShapeInput = Omit<CanvasShapeInstance, "space">;

/**
 * Helper type for creating new access right instances
 */
export type CreateAccessRightInput = Omit<AccessRightInstance, "space">;

/**
 * BlueprintComment instance (shape-threaded comments)
 */
export interface BlueprintCommentInstance extends Record<string, unknown> {
  externalId: string;
  space: string;
  blueprint?: DirectRelation;
  shape?: DirectRelation;
  parentComment?: DirectRelation;
  text: string;
  authorEmail: string;
  createdAt: string | Date;
  mentionedEmails?: string[];
  resolved?: boolean;
  // BlueprintComment v4 only: context kept for recovering the comment later
  linkedResourceExternalId?: string;
  linkedResourceSpace?: string;
  linkedResourceType?: "asset" | "timeseries";
  blueprintName?: string;
  sheetFile?: DirectRelation;
  archivedAt?: string;
}
