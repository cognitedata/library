import type { AccessControlSettings } from "@/Blueprint/service/app-settings.service";
import {
  APP_SETTINGS_INSTANCE_EXTERNAL_ID,
  APP_SETTINGS_VIEW,
  BLUEPRINT_SPACE,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";

/**
 * The access control in force: the DMS AppSettings node when it exists, otherwise app.json.
 * Roles (ServiceProvider) and the Settings page both read this, so a Settings save starts from
 * the groups that are really applied.
 */
export function resolveAccessControl(
  fromAppJson: AccessControlSettings,
  fromDms: { accessControl: AccessControlSettings } | null | undefined
): AccessControlSettings {
  return fromDms ? fromDms.accessControl : fromAppJson;
}

/**
 * Writes the two group lists to the AppSettings node (through v2, which every project has).
 * Nothing else is written: Settings does not edit the view triplets or field lists, and writing
 * the app's resolved values would copy app.json into DMS, where they would then win over it.
 * An upsert keeps the properties it leaves out.
 */
export async function saveAccessControl(
  client: CogniteClient,
  accessControl: AccessControlSettings
): Promise<void> {
  await client.instances.upsert({
    items: [
      {
        instanceType: "node",
        space: BLUEPRINT_SPACE,
        externalId: APP_SETTINGS_INSTANCE_EXTERNAL_ID,
        sources: [
          {
            source: {
              type: "view",
              space: APP_SETTINGS_VIEW.space,
              externalId: APP_SETTINGS_VIEW.externalId,
              version: APP_SETTINGS_VIEW.version,
            },
            properties: {
              superuserGroupIds: accessControl.superuserGroupIds,
              editorGroupIds: accessControl.editorGroupIds,
            },
          },
        ],
      },
    ],
  });
}
