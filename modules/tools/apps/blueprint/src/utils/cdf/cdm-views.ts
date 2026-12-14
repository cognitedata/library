/**
 * Cognite Core Data Model (CDM) View Definitions
 *
 * This file contains the view references for the core Cognite resources
 * in the cdf_cdm space. These views represent assets, timeseries, files,
 * and other core concepts in the Cognite Data Fusion platform.
 *
 * @see https://docs.cognite.com/cdf/data_modeling/
 */

import type { ViewReference } from "./index";

/**
 * The space containing the Cognite Core Data Model
 */
export const CDM_SPACE = "cdf_cdm";

/**
 * Current version of the CDM views
 */
export const CDM_VERSION = "v1";

/**
 * View reference for CogniteAsset
 * Represents physical or logical assets in your industrial facility
 */
export const COGNITE_ASSET_VIEW: ViewReference = {
  space: CDM_SPACE,
  externalId: "CogniteAsset",
  version: CDM_VERSION,
};

/**
 * View reference for CogniteTimeSeries
 * References to time series data
 */
export const COGNITE_TIMESERIES_VIEW: ViewReference = {
  space: CDM_SPACE,
  externalId: "CogniteTimeSeries",
  version: CDM_VERSION,
};

/**
 * View reference for CogniteFile
 * References to files stored in CDF
 */
export const COGNITE_FILE_VIEW: ViewReference = {
  space: CDM_SPACE,
  externalId: "CogniteFile",
  version: CDM_VERSION,
};

/**
 * View reference for CogniteEquipment
 * Specialized assets representing industrial equipment
 */
export const COGNITE_EQUIPMENT_VIEW: ViewReference = {
  space: CDM_SPACE,
  externalId: "CogniteEquipment",
  version: CDM_VERSION,
};

/**
 * View reference for CogniteDescribable
 * Mixin providing name, description, tags, and aliases
 */
export const COGNITE_DESCRIBABLE_VIEW: ViewReference = {
  space: CDM_SPACE,
  externalId: "CogniteDescribable",
  version: CDM_VERSION,
};
