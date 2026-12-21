import { useSettingsViewModel } from "@/Blueprint/hooks/useSettingsViewModel";
import type { ResourceViewConfig } from "@/Blueprint/service/app-settings.service";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { Tooltip } from "@cognite/cogs.js";
import { Divider, Flex } from "@cognite/cogs.js";

function ViewConfigDisplay({ label, value }: { label: string; value: ResourceViewConfig }) {
  return (
    <div className="mb-6">
      <h3 className="mb-3 text-base font-semibold">{label}</h3>
      <Flex gap={12} direction="column">
        {(
          [
            ["Space", "space"],
            ["View External ID", "externalId"],
            ["Version", "version"],
          ] as const
        ).map(([fieldLabel, field]) => (
          <Flex key={field} gap={8} alignItems="center">
            <span className="w-[140px] text-sm text-gray-500">{fieldLabel}</span>
            <span className="flex-1 font-mono text-sm font-medium text-gray-700">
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
    return <span className="text-[13px] italic text-gray-400">{emptyText}</span>;
  }

  return (
    <Flex gap={6} direction="column">
      {ids.map((id) => {
        const key = String(id);
        const name = nameMap.get(key);
        return (
          <Flex key={key} gap={6} alignItems="center">
            <span className="text-[13px] font-medium text-gray-700">{name ?? key}</span>
            {name && (
              <Tooltip content={`ID: ${key}`} placement="right">
                <button
                  type="button"
                  className="inline-flex h-3.5 w-3.5 shrink-0 cursor-default items-center justify-center rounded-full border border-gray-300 bg-transparent text-[9px] leading-none font-bold text-gray-400"
                >
                  i
                </button>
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
      <Flex alignItems="center" justifyContent="space-between" className="mb-3">
        <h3 className="m-0 text-base font-semibold">Access Control</h3>
      </Flex>

      <Flex gap={8} alignItems="center" className="mb-4">
        <span className="w-[140px] text-sm text-gray-500">Your Role</span>
        <Flex gap={6} alignItems="center">
          <span className="text-sm font-semibold capitalize text-gray-700">{roleLabels[role]}</span>
          <Tooltip content={roleDescriptions[role]} placement="right">
            <button
              type="button"
              className="inline-flex h-4 w-4 shrink-0 cursor-default items-center justify-center rounded-full border border-gray-300 bg-transparent text-[10px] leading-none font-bold text-gray-400"
            >
              i
            </button>
          </Tooltip>
        </Flex>
      </Flex>

      <Flex gap={16} direction="column">
        <div>
          <span className="mb-1.5 block text-[13px] text-gray-500">Superuser Groups</span>
          <GroupList
            ids={accessControl.superuserGroupIds}
            nameMap={groupNameMap}
            emptyText="None configured"
          />
        </div>

        <div>
          <span className="mb-1.5 block text-[13px] text-gray-500">Editor Groups</span>
          <GroupList
            ids={accessControl.editorGroupIds}
            nameMap={groupNameMap}
            emptyText="None configured"
          />
        </div>
      </Flex>

      <p className="mt-3 text-xs italic text-gray-400">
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
      <h3 className="m-0 mb-3 text-base font-semibold">Data Model Settings</h3>

      <p className="m-0 mb-4 text-xs leading-[1.45] text-gray-500">
        Asset, Time Series, and File view mappings are deployed with the Cognite Toolkit module
        config node (<code>blueprint_config</code>) and are read-only here.
      </p>

      {RESOURCE_KEYS.map((key, index) => {
        const value = config[key];
        if (!value) return null;
        return (
          <div key={key}>
            {index > 0 ? <Divider className="my-3" /> : null}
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
      <div className="p-8">
        <p className="text-gray-500">Loading settings...</p>
      </div>
    );
  }

  return (
    <div className="mx-auto max-w-[960px] px-6 py-8">
      <h2 className="mb-2 text-2xl font-bold">Application Settings</h2>
      <p className="mb-8 text-sm text-gray-500">
        Read-only reference of the project configuration deployed via Cognite Toolkit.
      </p>

      <div className="grid grid-cols-2 items-start gap-12">
        <div className="flex flex-col gap-8">
          <AccessControlDisplay vm={vm} />
        </div>
        <DataModelSettingsDisplay vm={vm} />
      </div>
    </div>
  );
}
