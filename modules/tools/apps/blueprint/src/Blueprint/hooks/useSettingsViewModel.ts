import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { saveAccessControl } from "@/Blueprint/service/access-control";
import type { AccessControlSettings } from "@/Blueprint/service/app-settings.service";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useCallback, useEffect, useMemo, useState } from "react";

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
  const { client } = useServiceContext();
  const { accessControl, config, setAccessControl } = useAppConfig();
  const { role, canAdminister } = useAppRole();

  const allConfiguredIds = useMemo(
    () => [...accessControl.superuserGroupIds, ...accessControl.editorGroupIds],
    [accessControl]
  );
  const groupNameMap = useGroupNames(allConfiguredIds);

  const [acDraft, setAcDraft] = useState<AccessControlSettings | null>(null);
  const [acSaving, setAcSaving] = useState(false);
  const [acSaveStatus, setAcSaveStatus] = useState<"idle" | "saved" | "error">("idle");

  const startAcEdit = useCallback(() => setAcDraft({ ...accessControl }), [accessControl]);
  const cancelAcEdit = useCallback(() => {
    setAcDraft(null);
    setAcSaveStatus("idle");
  }, []);

  const handleSaveAccessControl = useCallback(async () => {
    if (!acDraft) return;
    setAcSaving(true);
    setAcSaveStatus("idle");
    try {
      await saveAccessControl(client, acDraft);
      setAccessControl(acDraft);
      setAcSaveStatus("saved");
      setAcDraft(null);
      setTimeout(() => setAcSaveStatus("idle"), 3000);
    } catch {
      setAcSaveStatus("error");
    } finally {
      setAcSaving(false);
    }
  }, [client, acDraft, setAccessControl]);

  const acEditing = acDraft !== null;

  return {
    accessControl,
    config,
    role,
    canAdminister,
    groupNameMap,
    acDraft,
    setAcDraft,
    acSaving,
    acSaveStatus,
    acEditing,
    startAcEdit,
    cancelAcEdit,
    handleSaveAccessControl,
  };
}
