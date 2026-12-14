/**
 * Blueprint Data Model Validation Service
 *
 * Validates that the required data modeling components exist in CDF.
 * The actual data model is deployed via Cognite Toolkit from YAML files in:
 * data_modeling/
 *
 * This service only validates the deployment, it does not create the schema.
 *
 * Required components:
 * - Space: sp_blueprint_datamodel
 * - Containers: DigitalBlueprint, BackgroundFile, CanvasShape, CanvasShapeAttribute, SmartTag, AccessRight, BlueprintRuleGroup, BlueprintRuleOutput, BlueprintRuleBinding, BlueprintRuleGroupConfig, BlueprintRuleSet (legacy), BlueprintRule, BlueprintUser, AppSettings
 * - Views: same set as containers (v1 in sp_blueprint_datamodel) + BlueprintReport + BlueprintComment (v3 or v4)
 * - Data Model: BlueprintAppDataModel (any of SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS)
 * - Edge Types: blueprint.hasRuleGroup, shape.hasRuleGroup, blueprint.hasRuleSet (legacy)
 */

import type { ViewReference } from "@/utils/cdf";
import {
  ACCESS_RIGHT_VIEW,
  APP_SETTINGS_VIEW,
  BACKGROUND_FILE_VIEW,
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_REPORT_VIEW,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_SET_LEGACY_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  CANVAS_SHAPE_ATTRIBUTE_VIEW,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
  SMART_TAG_VIEW,
  SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS,
} from "@/utils/cdf/blueprint-views";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

const log = createLogger("BlueprintDataModel");

export class BlueprintDataModelService {
  private client: CogniteClient;
  private isValidated = false;

  constructor(client: CogniteClient) {
    this.client = client;
  }

  /**
   * Validates that all required data model components exist
   * This should be called once on app initialization
   */
  async validateDataModel(): Promise<{ valid: boolean; errors: string[] }> {
    if (this.isValidated) {
      return { valid: true, errors: [] };
    }

    const errors: string[] = [];

    try {
      // Validate space exists
      const spaceValid = await this.validateSpace();
      if (!spaceValid) {
        errors.push(`Space '${BLUEPRINT_SPACE}' not found. Deploy via Cognite Toolkit.`);
      }

      // Validate views exist
      const viewsValid = await this.validateViews();
      if (!viewsValid) {
        errors.push("One or more required views not found. Deploy via Cognite Toolkit.");
      }

      // Validate data model exists
      const dataModelValid = await this.validateDataModelRegistration();
      if (!dataModelValid) {
        errors.push("Data model BlueprintAppDataModel not found. Deploy via Cognite Toolkit.");
      }

      if (errors.length === 0) {
        this.isValidated = true;
        log.debug("Data model validation successful");
        return { valid: true, errors: [] };
      }
      log.debug("Data model validation info:", errors);
      return { valid: false, errors };
    } catch (error) {
      log.debug("Validation info:", error);
      errors.push(`Validation error: ${error instanceof Error ? error.message : String(error)}`);
      return { valid: false, errors };
    }
  }

  /**
   * Check if the blueprint space exists
   */
  private async validateSpace(): Promise<boolean> {
    try {
      const response = await this.client.spaces.retrieve([BLUEPRINT_SPACE]);
      return response.items.length > 0;
    } catch (error) {
      log.debug("Space validation info:", error);
      return false;
    }
  }

  /**
   * Check if all required views exist (BlueprintComment in either version)
   */
  private async validateViews(): Promise<boolean> {
    try {
      const requiredViews = [
        DIGITAL_BLUEPRINT_VIEW,
        BACKGROUND_FILE_VIEW,
        CANVAS_SHAPE_VIEW,
        CANVAS_SHAPE_ATTRIBUTE_VIEW,
        SMART_TAG_VIEW,
        ACCESS_RIGHT_VIEW,
        BLUEPRINT_RULE_GROUP_VIEW,
        BLUEPRINT_RULE_OUTPUT_VIEW,
        BLUEPRINT_RULE_BINDING_VIEW,
        BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
        BLUEPRINT_RULE_BUNDLE_VIEW,
        BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
        BLUEPRINT_RULE_SET_LEGACY_VIEW,
        BLUEPRINT_RULE_VIEW,
        BLUEPRINT_USER_VIEW,
        APP_SETTINGS_VIEW,
        BLUEPRINT_REPORT_VIEW,
      ];
      const commentViews = [BLUEPRINT_COMMENT_VIEW_V4, BLUEPRINT_COMMENT_VIEW];

      const response = await this.client.views.retrieve(
        [...requiredViews, ...commentViews].map((view) => ({
          space: view.space,
          externalId: view.externalId,
          version: view.version,
        }))
      );

      const key = (view: ViewReference) => `${view.space}:${view.externalId}:${view.version}`;
      const found = new Set(response.items.map(key));
      return (
        requiredViews.every((view) => found.has(key(view))) &&
        commentViews.some((view) => found.has(key(view)))
      );
    } catch (error) {
      log.debug("Views validation info:", error);
      return false;
    }
  }

  /**
   * Check if the data model is registered (in any supported version)
   */
  private async validateDataModelRegistration(): Promise<boolean> {
    try {
      const response = await this.client.dataModels.retrieve(
        SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS.map((version) => ({
          space: BLUEPRINT_SPACE,
          externalId: "BlueprintAppDataModel",
          version,
        }))
      );

      return response.items.length > 0;
    } catch (error) {
      log.debug("Data model registration validation info:", error);
      return false;
    }
  }

  /**
   * Get validation status without re-validating
   */
  isDataModelValidated(): boolean {
    return this.isValidated;
  }
}

export default BlueprintDataModelService;
