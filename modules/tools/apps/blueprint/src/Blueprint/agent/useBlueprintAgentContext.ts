import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import type { PreambleIntent, PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import { buildBlueprintRichPreamble } from "@/Blueprint/agent/blueprintToolHandlers";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useCallback } from "react";
import { useRecoilValue } from "recoil";

export function useBlueprintAgentContext(): {
  buildContextPreamble: (intent: PreambleIntent, targetHint?: PreambleTargetHint) => string;
} {
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const evaluation = useRecoilValue(latestRuleEvaluationAtom);
  const { config: appDmConfig } = useAppConfig();

  const buildContextPreamble = useCallback(
    (intent: PreambleIntent, targetHint: PreambleTargetHint = "both"): string => {
      if (!blueprint) {
        return "[Blueprint Context]\nNo blueprint loaded.\n[End Context]";
      }
      return buildBlueprintRichPreamble(
        blueprint,
        evaluation ?? undefined,
        appDmConfig,
        intent,
        targetHint
      );
    },
    [blueprint, evaluation, appDmConfig]
  );

  return { buildContextPreamble };
}
