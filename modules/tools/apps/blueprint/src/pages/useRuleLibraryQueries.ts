import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { type QueryClient, useQuery } from "@tanstack/react-query";

/** Stable React Query key prefixes for the Rule Library page. */
export const ruleLibraryKeys = {
  groupStubs: () => ["rule-library", "groups", "all"] as const,
  groupFull: (id: string) => ["rule-library", "groups", "full", id] as const,
  bundleStubs: () => ["rule-library", "bundles", "all"] as const,
  /** The same bundles with their member group ids (the import panel needs them). */
  bundleImportStubs: () => ["rule-library", "bundles", "all-with-groups"] as const,
  bundleMembers: (bundleId: string) => ["rule-library", "bundles", "members", bundleId] as const,
};

/**
 * Refreshes the group and bundle lists only. Never invalidate `["rule-library"]` as a whole: that
 * also drops every cached group's full rules, so rows lose their swatches until refetched.
 */
export function invalidateRuleLibraryStubs(queryClient: QueryClient): Promise<unknown> {
  return Promise.all(
    [
      ruleLibraryKeys.groupStubs(),
      ruleLibraryKeys.bundleStubs(),
      ruleLibraryKeys.bundleImportStubs(),
    ].map((queryKey) => queryClient.invalidateQueries({ queryKey, exact: true }))
  );
}

export const RULE_LIBRARY_DETAIL_STALE_MS = 60_000;

/** Loads global rule group / bundle stubs only (no eager full rule payloads). */
export function useRuleLibraryQueries() {
  const { blueprintService } = useServiceContext();

  const groupStubsQuery = useQuery({
    queryKey: ruleLibraryKeys.groupStubs(),
    queryFn: () =>
      blueprintService
        ? blueprintService.listGlobalImportableRuleGroups("", [])
        : Promise.resolve([]),
    enabled: Boolean(blueprintService),
  });

  const bundleStubsQuery = useQuery({
    queryKey: ruleLibraryKeys.bundleStubs(),
    queryFn: () =>
      blueprintService
        ? blueprintService.listGlobalImportableRuleBundlesWithGroupIds("", [])
        : Promise.resolve([]),
    enabled: Boolean(blueprintService),
  });

  return {
    groupStubs: groupStubsQuery.data ?? [],
    groupsLoading: groupStubsQuery.isLoading,
    groupsError: groupStubsQuery.error,

    bundleStubs: bundleStubsQuery.data ?? [],
    bundlesLoading: bundleStubsQuery.isLoading,
    bundlesError: bundleStubsQuery.error,
  };
}
