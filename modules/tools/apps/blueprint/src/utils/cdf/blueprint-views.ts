/**
 * Blueprint Data Model View References
 *
 * View definitions for the blueprint data modeling schema
 * Space: sp_blueprint_datamodel
 */

import type { ViewReference } from "./index";

/**
 * The space containing the Blueprint Data Model
 */
export const BLUEPRINT_SPACE = "sp_blueprint_datamodel";

/**
 * Version of the **composed** data model resource (`BlueprintAppDataModel` in CDF).
 * Bump when `data_modeling/BlueprintAppDataModel.DataModel.yaml` `version:` changes.
 * This is **not** the same as per-view versions (`BLUEPRINT_VERSION`).
 */
export const BLUEPRINT_APP_DATA_MODEL_VERSION = "v11";

/**
 * Data model versions the app accepts.
 */
export const SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS = ["v11"] as const;

/**
 * Current version of the blueprint views
 */
export const BLUEPRINT_VERSION = "v1";

/** CanvasShape view version (v2: Tier 1 filters; v3: blueprint → DigitalBlueprint/v3). */
export const CANVAS_SHAPE_VIEW_VERSION = "v3";

/** DigitalBlueprint view version (bumped when shapes relation targets CanvasShape/v3). */
export const DIGITAL_BLUEPRINT_VIEW_VERSION = "v3";

/** BlueprintReport view version (bumped when blueprint relation targets DigitalBlueprint/v3). */
export const BLUEPRINT_REPORT_VIEW_VERSION = "v3";

/**
 * View reference for DigitalBlueprint
 * Represents a complete blueprint configuration
 */
export const DIGITAL_BLUEPRINT_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "DigitalBlueprint",
  version: DIGITAL_BLUEPRINT_VIEW_VERSION,
};

/**
 * View reference for BackgroundFile
 * Represents CogniteFile instances positioned on the canvas
 */
export const BACKGROUND_FILE_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BackgroundFile",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for CanvasShape
 * Represents individual shapes drawn on the blueprint
 */
export const CANVAS_SHAPE_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "CanvasShape",
  version: CANVAS_SHAPE_VIEW_VERSION,
};

/**
 * View reference for SmartTag
 * Represents interactive tags linked to CDF resources
 */
export const SMART_TAG_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "SmartTag",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for AccessRight
 * Represents per-user access permissions
 */
export const ACCESS_RIGHT_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "AccessRight",
  version: "v1",
};

/**
 * View reference for BlueprintUser
 * User profile for blueprint application (implements CDF_User)
 */
export const BLUEPRINT_USER_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintUser",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for BlueprintRuleGroup
 */
export const BLUEPRINT_RULE_GROUP_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleGroup",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for BlueprintRuleOutput (typed rule styling)
 */
export const BLUEPRINT_RULE_OUTPUT_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleOutput",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for BlueprintRuleBinding (property bindings per rule)
 */
export const BLUEPRINT_RULE_BINDING_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleBinding",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for BlueprintRuleGroupConfig (enabled + display order per blueprint)
 */
export const BLUEPRINT_RULE_GROUP_CONFIG_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleGroupConfig",
  version: BLUEPRINT_VERSION,
};

export const BLUEPRINT_RULE_BUNDLE_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleBundle",
  version: BLUEPRINT_VERSION,
};

export const BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRuleBundleConfig",
  version: BLUEPRINT_VERSION,
};

/**
 * View reference for BlueprintRule
 * v2 adds the `metadata` json property for enriched spreadsheet import data.
 */
export const BLUEPRINT_RULE_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintRule",
  version: "v2",
};

/**
 * Edge type for blueprint -> rule group connections (new model)
 */
export const BLUEPRINT_HAS_RULE_GROUP_EDGE = {
  space: BLUEPRINT_SPACE,
  externalId: "blueprint.hasRuleGroup",
};

export const BUNDLE_HAS_RULE_GROUP_EDGE = {
  space: BLUEPRINT_SPACE,
  externalId: "bundle.hasRuleGroup",
};

export const BLUEPRINT_HAS_RULE_BUNDLE_EDGE = {
  space: BLUEPRINT_SPACE,
  externalId: "blueprint.hasRuleBundle",
};

/**
 * Edge type for canvas shape -> rule group assignment
 */
export const SHAPE_HAS_RULE_GROUP_EDGE = {
  space: BLUEPRINT_SPACE,
  externalId: "shape.hasRuleGroup",
};

/**
 * View reference for BlueprintReport
 * Saved blueprint analysis reports, implemented as CogniteFile nodes
 */
export const BLUEPRINT_REPORT_VIEW: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintReport",
  version: BLUEPRINT_REPORT_VIEW_VERSION,
};

/**
 * BlueprintComment v4: comments anchored to canvas shapes with linked resource, sheet file,
 * blueprint name, and `archivedAt`.
 */
export const BLUEPRINT_COMMENT_VIEW_V4: ViewReference = {
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintComment",
  version: "v4",
};

/** Saved sheet file copy view. */
export const sheetCopyView = {
  type: "view",
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintSheetCopy",
  version: "v1",
} as const;

/**
 * Helper to build the full 3-element property path for BlueprintReport view properties
 * @param property The property name (e.g. 'blueprint', 'blueprintName', 'savedByEmail', 'comparisonMetrics')
 * @returns The full path array for use in DMS filter queries
 */
export function blueprintReportViewPropertyPath(property: string): [string, string, string] {
  return [
    BLUEPRINT_SPACE,
    `${BLUEPRINT_REPORT_VIEW.externalId}/${BLUEPRINT_REPORT_VIEW.version}`,
    property,
  ];
}
