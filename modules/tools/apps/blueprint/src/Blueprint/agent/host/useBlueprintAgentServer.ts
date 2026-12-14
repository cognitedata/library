import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { dispatchBlueprintClientTool } from "@/Blueprint/agent/blueprintToolHandlers";
import {
  enqueueRegisterAgentServer,
  enqueueUnregisterAgentServer,
} from "@/Blueprint/agent/host/blueprintAgentServerQueue";
import { blueprintAgentServerUri } from "@/Blueprint/agent/host/blueprintHostConstants";
import { buildBlueprintAgentActions } from "@/Blueprint/agent/host/buildBlueprintAgentActions";
import { buildBlueprintAgentResources } from "@/Blueprint/agent/host/buildBlueprintAgentResources";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintComment, BlueprintDefinition } from "@/Blueprint/typings";
import { getRuntimeProject } from "@/config/deployment";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useHostAppApi } from "@/contexts/NavigationContext";
import type { CogniteOrnate } from "@/ornate";
import { selectedShapesAtom } from "@/ornate/state";
import { createAgentServer } from "@cognite/app-sdk";
import { type MutableRefObject, useEffect, useRef } from "react";
import { useRecoilCallback } from "recoil";

export type UseBlueprintAgentServerOptions = {
  blueprintExternalId: string;
  /** The blueprint has loaded: Fusion reads the summary resource when the server registers. */
  ready: boolean;
  /** Changes when the summary would read differently, so Fusion is handed a fresh one. */
  summaryKey: string;
  ornateViewer: MutableRefObject<CogniteOrnate | undefined> | undefined;
  getOpenCommentRootsByShapeId: () => Map<string, BlueprintComment[]>;
  getCommentResourceLabel: (shapeId: string) => string;
  requestSaveReport: (report: { title: string; markdown: string }) => void;
};

/**
 * What the summary resource reports that a user can change while the blueprint is open: its name
 * and rule groups. Live values (evaluations, selection) are read through the actions.
 */
export function agentSummaryKey(blueprint: BlueprintDefinition | undefined): string {
  if (!blueprint) return "";
  const groups = (blueprint.ruleGroups ?? []).map((group) => `${group.id}:${group.name}`);
  return JSON.stringify([blueprint.name ?? "", groups]);
}

/**
 * Registers the open blueprint with Fusion's Atlas sidebar while the page is mounted inside
 * Fusion and the blueprint agent is available. Fusion keeps the summary it read at registration,
 * so the server is registered only once the blueprint has loaded, and again when `summaryKey`
 * changes.
 */
export function useBlueprintAgentServer({
  blueprintExternalId,
  ready,
  summaryKey,
  ornateViewer,
  getOpenCommentRootsByShapeId,
  getCommentResourceLabel,
  requestSaveReport,
}: UseBlueprintAgentServerOptions): void {
  const hostApi = useHostAppApi();
  const agentId = useBlueprintAgentId();
  const { client: sdk } = useServiceContext();
  const { config: appDmConfig } = useAppConfig();

  const latest = useRef({
    sdk,
    appDmConfig,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel,
    requestSaveReport,
  });
  useEffect(() => {
    latest.current = {
      sdk,
      appDmConfig,
      getOpenCommentRootsByShapeId,
      getCommentResourceLabel,
      requestSaveReport,
    };
  });

  // Read on demand: subscribing would re-render the whole page on every selection change.
  const readBlueprintState = useRecoilCallback(
    ({ snapshot }) =>
      () => ({
        blueprint: snapshot.getLoadable(activeBlueprintAtom).getValue(),
        evaluation: snapshot.getLoadable(latestRuleEvaluationAtom).getValue(),
        selectedShapeIds: snapshot
          .getLoadable(selectedShapesAtom)
          .getValue()
          .map((node) => node.id()),
      }),
    []
  );

  useEffect(() => {
    if (!hostApi || !agentId || !blueprintExternalId || !ready) return;
    void summaryKey;

    const getOrnateViewer = () => ornateViewer?.current;
    // Named after the app's id in this project; the same name unregisters it.
    const project = getRuntimeProject();
    const serverUri = blueprintAgentServerUri(project);
    const server = createAgentServer({
      uri: serverUri,
      actions: buildBlueprintAgentActions({
        dispatchClientTool: (toolName, args) => {
          const current = latest.current;
          const { blueprint, evaluation } = readBlueprintState();
          return dispatchBlueprintClientTool(toolName, args, {
            blueprint,
            evaluation,
            appDmConfig: current.appDmConfig,
            sdk: current.sdk,
            getLiveOrnateExport: () => getOrnateViewer()?.export(),
            getOpenCommentRootsByShapeId: current.getOpenCommentRootsByShapeId,
            getCommentResourceLabel: current.getCommentResourceLabel,
          });
        },
        getOrnateViewer,
        requestSaveReport: (report) => latest.current.requestSaveReport(report),
      }),
      resources: buildBlueprintAgentResources({
        project,
        getSummaryInput: () => {
          const { blueprint, evaluation, selectedShapeIds } = readBlueprintState();
          return {
            blueprintExternalId,
            blueprint,
            evaluation,
            appDmConfig: latest.current.appDmConfig,
            viewer: getOrnateViewer(),
            selectedShapeIds,
          };
        },
      }),
    });

    void enqueueRegisterAgentServer(hostApi, server);
    return () => {
      void enqueueUnregisterAgentServer(hostApi, serverUri);
    };
  }, [hostApi, agentId, blueprintExternalId, ready, summaryKey, ornateViewer, readBlueprintState]);
}
