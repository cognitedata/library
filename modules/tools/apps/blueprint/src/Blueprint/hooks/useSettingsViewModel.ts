import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useEffect, useMemo, useState } from "react";

function useGroupNames(ids: (string | number)[]): Map<string, string> {
  const { client } = useServiceContext();
  const [nameMap, setNameMap] = useState<Map<string, string>>(new Map());

  useEffect(() => {
    if (!client || ids.length === 0) return;

    client.groups
      .list({ all: true })
      .then((groups) => {
        const map = new Map<string, string>();
        for (const g of groups) {
          map.set(String(g.id), g.name);
        }
        setNameMap(map);
      })
      .catch(() => {});
  }, [client, ids]);

  return nameMap;
}

export function useSettingsViewModel() {
  const { accessControl, config } = useAppConfig();
  const { role, canAdminister } = useAppRole();

  const allConfiguredIds = useMemo(
    () => [...accessControl.superuserGroupIds, ...accessControl.editorGroupIds],
    [accessControl]
  );
  const groupNameMap = useGroupNames(allConfiguredIds);

  return {
    accessControl,
    config,
    role,
    canAdminister,
    groupNameMap,
  };
}
