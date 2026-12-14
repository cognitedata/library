/**
 * Shared Infrastructure View References
 *
 * View definitions from cdf_apps_shared space for reusable components:
 * - User profiles (CDF_User)
 * - User-created content tracking (Creatable)
 * - Rule engine (CogniteRuleSet, CogniteRule, CogniteRuleOutput)
 * - Resource attributes (CogniteResourceAttribute)
 * - Rule target assignments (CogniteAssignedRuleTarget)
 */

import type { ViewReference } from "./index";

/**
 * The space containing shared Cognite app infrastructure
 */
export const SHARED_SPACE = "cdf_apps_shared";

/**
 * Current version of the shared views
 */
export const SHARED_VERSION = "v1";

/**
 * View reference for CDF_User
 * User profile proxy node with email, name, and preferences
 */
export const CDF_USER_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CDF_User",
  version: SHARED_VERSION,
};

/**
 * View reference for Creatable
 * Mixin for user-created content with visibility, createdBy, updatedBy, isArchived
 */
export const CREATABLE_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "Creatable",
  version: SHARED_VERSION,
};

/**
 * View reference for CogniteRuleSet
 * Named, prioritized bundle of rules
 */
export const COGNITE_RULE_SET_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CogniteRuleSet",
  version: SHARED_VERSION,
};

/**
 * View reference for CogniteRule
 * Individual rule with expression and priority
 */
export const COGNITE_RULE_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CogniteRule",
  version: SHARED_VERSION,
};

/**
 * View reference for CogniteRuleOutput
 * Rule output styling (fill, outline, text)
 */
export const COGNITE_RULE_OUTPUT_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CogniteRuleOutput",
  version: SHARED_VERSION,
};

/**
 * View reference for CogniteResourceAttribute
 * Resource data binding for rule evaluation
 */
export const COGNITE_RESOURCE_ATTRIBUTE_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CogniteResourceAttribute",
  version: SHARED_VERSION,
};

/**
 * View reference for CogniteAssignedRuleTarget
 * Assigns rule sets and attributes to a target entity
 */
export const COGNITE_ASSIGNED_RULE_TARGET_VIEW: ViewReference = {
  space: SHARED_SPACE,
  externalId: "CogniteAssignedRuleTarget",
  version: SHARED_VERSION,
};

/**
 * Edge type references from cdf_apps_shared
 */
export const REFERENCES_COGNITE_RULE = {
  space: SHARED_SPACE,
  externalId: "referencesCogniteRule",
};

export const REFERENCES_COGNITE_RULE_OUTPUT = {
  space: SHARED_SPACE,
  externalId: "referencesCogniteRuleOutput",
};

export const REFERENCES_COGNITE_RULE_SET = {
  space: SHARED_SPACE,
  externalId: "referencesCogniteRuleSet",
};

export const REFERENCES_COGNITE_RESOURCE_ATTRIBUTE = {
  space: SHARED_SPACE,
  externalId: "referencesCogniteResourceAttribute",
};
