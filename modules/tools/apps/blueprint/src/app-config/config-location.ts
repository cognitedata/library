/**
 * Fixed location of the single Blueprint config node.
 * These identifiers are literals in the Toolkit module as well.
 * The view version is not fixed: startup reads it from the latest data model.
 */

export const BLUEPRINT_CONFIG_LOCATION = {
  schemaSpace: "dm_sol_blueprint_app",
  instanceSpace: "inst_blueprint_app_config",
  dataModelExternalId: "BlueprintConfig_SOL",
  viewExternalId: "BlueprintConfig",
  nodeExternalId: "blueprint_config",
} as const;
