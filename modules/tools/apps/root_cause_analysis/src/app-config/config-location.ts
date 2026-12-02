/**
 * Fixed location of the single RCA config node.
 * These identifiers are literals in the toolkit module as well.
 * The view version is not fixed: startup reads it from the latest data model.
 */

export const RCA_CONFIG_LOCATION = {
	schemaSpace: "dm_sol_rca_app",
	instanceSpace: "inst_rca_app_config",
	dataModelExternalId: "RCAConfig_SOL",
	viewExternalId: "RCAConfig",
	nodeExternalId: "rca_config",
} as const;
