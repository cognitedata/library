import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import type { ResourceViewConfig } from "@/Blueprint/service/app-settings.service";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/aura/tooltip";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { Divider, Flex } from "@cognite/cogs.js";

function ViewConfigDisplay({ label, value }: { label: string; value: ResourceViewConfig }) {
  return (
    <div style={{ marginBottom: 24 }}>
      <h3 style={{ marginBottom: 12, fontSize: 16, fontWeight: 600 }}>{label}</h3>
      <Flex gap={12} direction="column">
        {(
          [
            ["Space", "space"],
            ["View External ID", "externalId"],
            ["Version", "version"],
          ] as const
        ).map(([fieldLabel, field]) => (
          <Flex key={field} gap={8} alignItems="center">
            <span style={{ width: 140, fontSize: 14, color: "#6b7280" }}>{fieldLabel}</span>
            <span
              style={{
                flex: 1,
                fontSize: 14,
                fontFamily: "monospace",
                fontWeight: 500,
                color: "#374151",
              }}
            >
              {value[field]}
            </span>
          </Flex>
        ))}
      </Flex>
    </div>
  );
}

function GroupList({
  ids,
  nameMap,
  emptyText,
}: {
  ids: (string | number)[];
  nameMap: Map<string, string>;
  emptyText: string;
}) {
  if (ids.length === 0) {
    return <span style={{ fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>{emptyText}</span>;
  }

  return (
    <Flex gap={6} direction="column">
      {ids.map((id) => {
        const key = String(id);
        const name = nameMap.get(key);
        return (
          <Flex key={key} gap={6} alignItems="center">
            <span style={{ fontSize: 13, fontWeight: 500, color: "#374151" }}>{name ?? key}</span>
            {name && (
              <Tooltip>
                <TooltipTrigger asChild>
                  <button
                    type="button"
                    style={{
                      display: "inline-flex",
                      alignItems: "center",
                      justifyContent: "center",
                      width: 14,
                      height: 14,
                      borderRadius: "50%",
                      border: "1px solid #d1d5db",
                      background: "transparent",
                      cursor: "default",
                      fontSize: 9,
                      fontWeight: 700,
                      color: "#9ca3af",
                      lineHeight: 1,
                      flexShrink: 0,
                    }}
                  >
                    i
                  </button>
                </TooltipTrigger>
                <TooltipContent side="right">ID: {key}</TooltipContent>
              </Tooltip>
            )}
          </Flex>
        );
      })}
    </Flex>
  );
}

function AccessControlDisplay({ vm }: { vm: ReturnType<typeof useSettingsViewModel> }) {
  const { accessControl, groupNameMap, role } = vm;

  const roleLabels: Record<string, string> = {
    viewer: "Viewer",
    editor: "Editor",
    superuser: "Superuser",
  };

  const roleDescriptions: Record<string, string> = {
    viewer: "Read-only access to public/shared blueprints",
    editor: "Can create, edit, and delete own blueprints",
    superuser: "All editor rights plus admin actions",
  };

  return (
    <div>
      <Flex alignItems="center" justifyContent="space-between" style={{ marginBottom: 12 }}>
        <h3 style={{ margin: 0, fontSize: 16, fontWeight: 600 }}>Access Control</h3>
      </Flex>

      <Flex gap={8} alignItems="center" style={{ marginBottom: 16 }}>
        <span style={{ width: 140, fontSize: 14, color: "#6b7280" }}>Your Role</span>
        <Flex gap={6} alignItems="center">
          <span
            style={{ fontSize: 14, fontWeight: 600, color: "#374151", textTransform: "capitalize" }}
          >
            {roleLabels[role]}
          </span>
          <Tooltip>
            <TooltipTrigger asChild>
              <button
                type="button"
                style={{
                  display: "inline-flex",
                  alignItems: "center",
                  justifyContent: "center",
                  width: 16,
                  height: 16,
                  borderRadius: "50%",
                  border: "1px solid #d1d5db",
                  background: "transparent",
                  cursor: "default",
                  fontSize: 10,
                  fontWeight: 700,
                  color: "#9ca3af",
                  lineHeight: 1,
                  flexShrink: 0,
                }}
              >
                i
              </button>
            </TooltipTrigger>
            <TooltipContent side="right">{roleDescriptions[role]}</TooltipContent>
          </Tooltip>
        </Flex>
      </Flex>

      <Flex gap={16} direction="column">
        <div>
          <span style={{ display: "block", fontSize: 13, color: "#6b7280", marginBottom: 6 }}>
            Superuser Groups
          </span>
          <GroupList
            ids={accessControl.superuserGroupIds}
            nameMap={groupNameMap}
            emptyText="None configured"
          />
        </div>

        <div>
          <span style={{ display: "block", fontSize: 13, color: "#6b7280", marginBottom: 6 }}>
            Editor Groups
          </span>
          <GroupList
            ids={accessControl.editorGroupIds}
            nameMap={groupNameMap}
            emptyText="None configured"
          />
        </div>
      </Flex>

      <p style={{ fontSize: 12, color: "#9ca3af", marginTop: 12, fontStyle: "italic" }}>
        Access control groups are deployed with the Cognite Toolkit module and are read-only here.
      </p>
    </div>
  );
}

const RESOURCE_KEYS = ["Asset", "Time Series", "File"] as const;

function DataModelSettingsDisplay({ vm }: { vm: ReturnType<typeof useSettingsViewModel> }) {
  const { config } = vm;

  return (
    <div>
      <h3 style={{ margin: 0, fontSize: 16, fontWeight: 600, marginBottom: 12 }}>
        Data Model Settings
      </h3>

      <p style={{ margin: "0 0 16px", fontSize: 12, color: "#6b7280", lineHeight: 1.45 }}>
        Asset, Time Series, and File view mappings are deployed with the Cognite Toolkit module
        config node (<code>blueprint_config</code>) and are read-only here.
      </p>

      {RESOURCE_KEYS.map((key, index) => {
        const value = config[key];
        if (!value) return null;
        return (
          <div key={key}>
            {index > 0 ? <Divider style={{ margin: "12px 0" }} /> : null}
            <ViewConfigDisplay label={key} value={value} />
          </div>
        );
      })}
    </div>
  );
}

export function Settings() {
  const vm = useSettingsViewModel();
  const { isLoading } = useAppConfig();

  if (isLoading) {
    return (
      <div style={{ padding: 32 }}>
        <p style={{ color: "#6b7280" }}>Loading settings...</p>
      </div>
    );
  }

  return (
    <div style={{ maxWidth: 960, margin: "0 auto", padding: "32px 24px" }}>
      <h2 className="text-2xl font-bold mb-2">Application Settings</h2>
      <p style={{ marginBottom: 32, color: "#6b7280", fontSize: 14 }}>
        Read-only reference of the project configuration deployed via Cognite Toolkit.
      </p>

      <div
        style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 48, alignItems: "start" }}
      >
        <div style={{ display: "flex", flexDirection: "column", gap: 32 }}>
          <AccessControlDisplay vm={vm} />
        </div>
        <DataModelSettingsDisplay vm={vm} />
      </div>
    </div>
  );
}
