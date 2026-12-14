/**
 * Static surface of {@link BlueprintDMSService} for DI and tests.
 * Call sites use the real class object as `typeof BlueprintDMSService`.
 */

import type { AccessControlSettings, AppSettings } from "@/Blueprint/service/app-settings.service";
import type { RuleBundle, RuleGroup, User } from "@/Blueprint/typings";
import type { CogniteClient } from "@cognite/sdk";

export interface IBlueprintDMSServiceStatic {
  ensureBlueprintUser(client: CogniteClient, user: User): Promise<string>;
  saveGlobalRuleGroup(client: CogniteClient, group: RuleGroup): Promise<void>;
  deleteGlobalRuleGroup(
    client: CogniteClient,
    groupId: string,
    callerRuleIds: string[]
  ): Promise<void>;
  saveGlobalRuleBundle(
    client: CogniteClient,
    bundle: RuleBundle,
    options?: { allowRemoveAllMembers?: boolean }
  ): Promise<void>;
  deleteGlobalRuleBundle(client: CogniteClient, bundleId: string): Promise<void>;
  fetchGlobalRuleGroupFull(client: CogniteClient, groupId: string): Promise<RuleGroup | null>;
  fetchBundleMemberGroupIds(client: CogniteClient, bundleId: string): Promise<string[]>;
  loadAppConfig(client: CogniteClient): Promise<{
    accessControl: AccessControlSettings;
    dataModelSettings: AppSettings | null;
    fileInspectorFieldsFromDms?: string[];
    assetCardFieldsFromDms?: string[];
  } | null>;
  saveAppConfig(
    client: CogniteClient,
    accessControl: AccessControlSettings,
    dataModelForUpsert: AppSettings
  ): Promise<void>;
}
