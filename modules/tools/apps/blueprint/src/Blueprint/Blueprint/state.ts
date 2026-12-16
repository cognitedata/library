import type { RuleOutput } from "@/Blueprint/typings/index";
import { atom } from "recoil";

export const latestRuleEvaluationAtom = atom<
  {
    shapeKey: string;
    output: RuleOutput[];
    errors: string[];
  }[]
>({
  key: "latestRuleEvaluation",
  default: undefined,
});

/** Canvas-painted rule outputs (same source as TS/asset cards). Sidebar reads this when eval atom publish is skipped. */
export const canvasRuleGroupResultsAtom = atom<Record<string, RuleOutput[]>>({
  key: "canvasRuleGroupResults",
  default: {},
});

/** Set synchronously on toggle before persist/refetch; cleared when eval fully idle. */
export const ruleEvaluationRequestedAtom = atom<boolean>({
  key: "ruleEvaluationRequested",
  default: false,
});

/** UI busy: requested + fetch + main-thread eval loop (G3.11 drawer feedback). */
export const ruleEvaluationFetchingAtom = atom<boolean>({
  key: "ruleEvaluationFetching",
  default: false,
});

/** True while the 3359-shape eval loop runs on the main thread (not covered by React Query isFetching). */
export const ruleEvaluationComputingAtom = atom<boolean>({
  key: "ruleEvaluationComputing",
  default: false,
});
