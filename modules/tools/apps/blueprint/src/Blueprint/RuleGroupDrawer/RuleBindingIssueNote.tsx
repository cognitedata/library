import type { PropertyBinding } from "@/Blueprint/typings";
import { loadBindingViewIndex } from "@/utils/cdf/data-sources/catalog";
import { bindingIssues } from "@/utils/cdf/data-sources/resolve-binding";
import { bindingViewRef, viewKey } from "@/utils/cdf/data-sources/view-ref";
import { useSDK } from "@/utils/react";
import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import { useRecoilValue } from "recoil";

import { ruleValueStatusAtom, ruleValueStatusText } from "./rule-value-status";

export const RULE_BINDING_INDEX_QUERY_KEY = ["rules", "binding-view-index"] as const;

/**
 * The messages for a rule's bindings that read nothing (the property is in neither the bound view
 * nor a view that extends it). Empty until the view definitions are read, and when all is well.
 */
export function useRuleBindingIssues(
  bindings: ReadonlyArray<PropertyBinding> | undefined
): string[] {
  const { sdk } = useSDK();
  const key = useMemo(
    () =>
      (bindings ?? [])
        .map((b) => {
          const ref = bindingViewRef(b);
          return `${ref ? viewKey(ref) : "?"}#${b.property ?? ""}#${b.extractor ?? ""}`;
        })
        .sort()
        .join("|"),
    [bindings]
  );
  const query = useQuery({
    queryKey: [...RULE_BINDING_INDEX_QUERY_KEY, key],
    queryFn: async () => {
      const index = await loadBindingViewIndex(sdk!, bindings ?? []);
      // A partial index is not cached as the answer: React Query retries the read.
      if (index.complete === false) throw new Error("Couldn't read every view definition");
      return index;
    },
    enabled: Boolean(sdk) && key.length > 0,
    staleTime: Number.POSITIVE_INFINITY,
    gcTime: 30 * 60 * 1000,
    refetchOnWindowFocus: false,
    retry: 3,
    retryDelay: (attempt) => Math.min(1000 * 2 ** attempt, 15_000),
  });
  return useMemo(() => {
    if (!query.data) return [];
    return [
      ...new Set(
        bindingIssues({ propertyBinding: bindings ?? [] }, query.data).map((i) => i.message)
      ),
    ];
  }, [bindings, query.data]);
}

/** What evaluation found for a rule's values (retrying a failed read, or no value on some assets). */
function RuleValueStatusLine({ ruleId }: { ruleId: string }) {
  const status = useRecoilValue(ruleValueStatusAtom)[ruleId];
  if (!status) return null;
  return (
    <span
      data-testid="rule-value-status"
      data-state={status.state}
      role="note"
      className={`mt-0.5 block text-xs leading-snug ${
        status.state === "retrying" ? "text-amber-700" : "text-gray-500"
      }`}
    >
      {ruleValueStatusText(status)}
    </span>
  );
}

/**
 * Muted lines under a rule: its property can't be read (the binding issue), or evaluation couldn't
 * read or found no value for it (`ruleId` names the rule; without it only the binding issue shows).
 * Renders nothing when all is well.
 */
export function RuleBindingIssueNote({
  bindings,
  ruleId,
}: {
  bindings: ReadonlyArray<PropertyBinding> | undefined;
  ruleId?: string;
}) {
  const issues = useRuleBindingIssues(bindings);
  return (
    <>
      {issues.length > 0 ? (
        <span
          data-testid="rule-binding-issue"
          role="note"
          className="mt-0.5 block text-xs leading-snug text-amber-700"
        >
          {issues.join("; ")}
        </span>
      ) : null}
      {ruleId ? <RuleValueStatusLine ruleId={ruleId} /> : null}
    </>
  );
}
