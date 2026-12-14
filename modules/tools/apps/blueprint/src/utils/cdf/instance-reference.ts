/**
 * Reference to a CDF Data Modeling instance
 *
 * This type is used to store references to DMS instances (files, assets, timeseries, etc.)
 * with complete metadata needed to fetch and work with them.
 */
export interface InstanceReference {
  /**
   * External ID of the instance
   */
  externalId: string;

  /**
   * Space where the instance is stored
   * Examples: 'sp_blueprint_dm', 'cdf_cdm', 'sp_workmate_lervik_data'
   */
  space: string;

  /**
   * View information for fetching the instance
   */
  view: {
    /**
     * Space where the view is defined (usually 'cdf_cdm')
     */
    space: string;

    /**
     * External ID of the view (e.g., 'CogniteFile', 'CogniteAsset')
     */
    externalId: string;

    /**
     * Version of the view (e.g., 'v1')
     */
    version: string;
  };

  /**
   * Legacy Files API numeric ID (for backwards compatibility)
   */
  id?: number | string;

  /**
   * Resource type for clarity and type-specific handling
   */
  resourceType?: "file" | "asset" | "timeseries" | "equipment";
}
