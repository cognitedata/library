import { useEffect, useRef } from "react";
import { useRecoilValue, useSetRecoilState } from "recoil";
import {
  ruleEvaluationComputingAtom,
  ruleEvaluationFetchingAtom,
  ruleEvaluationRequestedAtom,
} from "./state";

interface EvalStatusSyncerProps {
  queryIsPending: boolean;
  queryIsFetching: boolean;
}

/**
 * Isolated component that subscribes to eval status atoms and syncs derived
 * `ruleEvaluationFetchingAtom`. Extracted from Blueprint.tsx so the eval atom
 * subscriptions don't force Blueprint (with its large render tree) to re-render
 * on every eval pass.
 */
export function EvalStatusSyncer({ queryIsPending, queryIsFetching }: EvalStatusSyncerProps) {
  const ruleEvaluationRequested = useRecoilValue(ruleEvaluationRequestedAtom);
  const setRuleEvaluationRequested = useSetRecoilState(ruleEvaluationRequestedAtom);
  const setRuleEvaluationFetching = useSetRecoilState(ruleEvaluationFetchingAtom);
  const ruleEvaluationComputing = useRecoilValue(ruleEvaluationComputingAtom);
  const ruleEvalQueryWasBusyRef = useRef(false);

  useEffect(() => {
    const queryBusy = queryIsPending || queryIsFetching || ruleEvaluationComputing;
    if (queryBusy || ruleEvaluationRequested) {
      ruleEvalQueryWasBusyRef.current = true;
    }
    setRuleEvaluationFetching(Boolean(ruleEvaluationRequested || queryBusy));
    // Do not clear the request latch until a refetch/eval cycle has actually run — otherwise
    // the drawer banner disappears in the same frame as requestRuleEvaluation().
    if (ruleEvalQueryWasBusyRef.current && !queryBusy) {
      setRuleEvaluationRequested(false);
      ruleEvalQueryWasBusyRef.current = false;
    }
  }, [
    queryIsPending,
    queryIsFetching,
    ruleEvaluationRequested,
    ruleEvaluationComputing,
    setRuleEvaluationFetching,
    setRuleEvaluationRequested,
  ]);

  return null;
}
