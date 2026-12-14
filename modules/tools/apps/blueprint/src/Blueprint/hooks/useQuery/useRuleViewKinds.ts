import type { RuleGroup } from "@/Blueprint/typings";
import type { ViewKinds } from "@/Blueprint/utils/rule-targeting";
import { bindingViewsOf, loadRuleViewKindsWithStatus } from "@/utils/cdf/data-sources/catalog";
import { viewKey } from "@/utils/cdf/data-sources/view-ref";
import { useSDK } from "@/utils/react";
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";

export const RULE_VIEW_KINDS_QUERY_KEY = ["rules", "view-kinds"] as const;

/**
 * The kind (asset, time series, file) of every view the rule groups bind to, as rule targeting
 * needs it. Undefined until the definitions have been read: callers that decide which groups apply
 * wait for it rather than guess from view names.
 */
export function useRuleViewKinds(ruleGroups: ReadonlyArray<RuleGroup> | undefined): ViewKinds {
  const { sdk } = useSDK();
  const keys = useMemo(
    () => [...new Set(bindingViewsOf(ruleGroups).map((view) => viewKey(view)))].sort(),
    [ruleGroups]
  );
  const ruleGroupsKey = keys.join("|");
  const query = useQuery({
    queryKey: [...RULE_VIEW_KINDS_QUERY_KEY, ruleGroupsKey],
    queryFn: async () => {
      const { kinds, complete } = await loadRuleViewKindsWithStatus(sdk!, ruleGroups);
      // A partial answer is not cached as the answer: React Query retries the read.
      if (!complete) throw new Error("Couldn't read every rule view definition");
      return kinds;
    },
    enabled: Boolean(sdk),
    staleTime: Number.POSITIVE_INFINITY,
    gcTime: 30 * 60 * 1000,
    refetchOnWindowFocus: false,
    retry: 3,
    retryDelay: (attempt) => Math.min(1000 * 2 ** attempt, 15_000),
  });
  return query.data;
}
