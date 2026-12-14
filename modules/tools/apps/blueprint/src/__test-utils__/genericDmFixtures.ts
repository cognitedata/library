/**
 * Customer-agnostic DMS view/space identifiers for unit tests.
 * Use these instead of a deployment's own view and space names
 * so tests run the same on white-label and customer branches.
 */

/** View definition space (schema / read model). */
export const TEST_VIEW_SPACE = "sp_enterprise_read";

/** Instance data space (where asset nodes live — often differs from view space). */
export const TEST_INSTANCE_SPACE = "sp_customer_assets";

/** Space for maintenance / work-order relation instances. */
export const TEST_RELATION_SPACE = "sp_maintenance_ops";

/** File instance space for diagram PDF tests. */
export const TEST_FILE_SPACE = "sp_customer_files";

export const TEST_ASSET_VIEW = {
  space: TEST_VIEW_SPACE,
  externalId: "EnterpriseAsset",
  version: "v1",
} as const;

export const TEST_WORK_ORDER_VIEW = {
  space: TEST_RELATION_SPACE,
  externalId: "WorkOrder",
  version: "v1",
} as const;

/** Typical P&ID-linked asset externalId shape (not tied to any customer site). */
export const TEST_ASSET_EXTERNAL_ID = "Asset Information-PLANT-LOC-1001";

export const TEST_ASSET_EXTERNAL_ID_ALT = "Asset Information-PLANT-LOC-1002";

/** Short equipment tag used in relation fan-out / dedupe tests. */
export const TEST_EQUIPMENT_TAG = "P-1001";
