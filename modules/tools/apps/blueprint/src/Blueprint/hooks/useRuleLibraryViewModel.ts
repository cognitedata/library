import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { sortByNameThenId } from "@/Blueprint/utils/list-order";
import {
  defaultRulesImportSheetName,
  listRulesSpreadsheetSheetNames,
  matchCogniteTimeSeriesInstance,
  parseRulesSpreadsheet,
  validateRulesSpreadsheetSheet,
} from "@/Blueprint/utils/parseRulesSpreadsheet";
import type { MatchedRow, ParsedRulesSpreadsheet } from "@/Blueprint/utils/parseRulesSpreadsheet";
import { spreadsheetImportRuleNames } from "@/Blueprint/utils/spreadsheetImportRuleNames";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useAppConfig } from "@/contexts/app-config-context";
import {
  RULE_LIBRARY_DETAIL_STALE_MS,
  invalidateRuleLibraryStubs,
  ruleLibraryKeys,
} from "@/pages/useRuleLibraryQueries";
import { extractInstanceProps } from "@/utils/cdf";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { runWithPool } from "@/utils/cdf/dms-concurrency";
import { useQueryClient } from "@tanstack/react-query";
import type { Dispatch, RefObject, SetStateAction } from "react";
import { useCallback, useMemo, useRef, useState } from "react";
import { v4 as uuid } from "uuid";

import { useRuleLibraryQueries } from "@/pages/useRuleLibraryQueries";
import { createLogger } from "@/utils/logger";

const log = createLogger("useRuleLibraryViewModel");

function errorMessage(error: unknown): string | undefined {
  return error instanceof Error && error.message ? error.message : undefined;
}

function stripExtension(fileName: string): string {
  const i = fileName.lastIndexOf(".");
  if (i <= 0) return fileName;
  return fileName.slice(0, i);
}

export type ImportConfirmState = {
  parsed: ParsedRulesSpreadsheet;
  matched: MatchedRow[];
  allTimeseries: CogniteTimeSeriesInstance[];
  tsView: { space: string; externalId: string; version: string };
  sourceFileBaseName: string;
};

export type UseRuleLibraryViewModelOptions = {
  fileInputRef: RefObject<HTMLInputElement | null>;
  setEditingGroup: Dispatch<SetStateAction<RuleGroup | null>>;
  setEditingBundle: Dispatch<SetStateAction<RuleBundle | null>>;
};

type SpreadsheetLoadResult =
  | { success: true }
  | { success: false; warnings: string[] }
  | { success: false; cancelled: true };

export function useRuleLibraryViewModel({
  fileInputRef,
  setEditingGroup,
  setEditingBundle,
}: UseRuleLibraryViewModelOptions) {
  const { client, dmsService } = useServiceContext();
  const { config: appDmConfig } = useAppConfig();
  const queryClient = useQueryClient();
  const toast = useOptionalToast();

  const [search, setSearch] = useState("");
  const [importLoading, setImportLoading] = useState(false);
  const [importWarnings, setImportWarnings] = useState<string[]>([]);
  const [importConfirm, setImportConfirm] = useState<ImportConfirmState | null>(null);
  const [importConfirmLoading, setImportConfirmLoading] = useState(false);
  const [importSheetDialog, setImportSheetDialog] = useState<{
    file: File;
    sheetNames: string[];
    selectedSheet: string;
    schemaError: string | null;
  } | null>(null);
  const [importSheetActionLoading, setImportSheetActionLoading] = useState(false);
  const importLoadGenerationRef = useRef(0);
  const [spreadsheetImportGroupsOverlay, setSpreadsheetImportGroupsOverlay] = useState<
    RuleGroup[] | null
  >(null);

  // Multi-select state
  const [selectedGroupIds, setSelectedGroupIds] = useState<Set<string>>(new Set());
  const [bulkAction, setBulkAction] = useState<"add-to-bundle" | null>(null);
  const [bulkDeleting, setBulkDeleting] = useState(false);
  const [bulkDeleteConfirm, setBulkDeleteConfirm] = useState(false);
  const [bulkAddLoading, setBulkAddLoading] = useState(false);

  const { groupStubs, groupsLoading, groupsError, bundleStubs, bundlesLoading, bundlesError } =
    useRuleLibraryQueries();

  const fetchGroupFullCached = useCallback(
    async (groupId: string) => {
      const full = await queryClient.fetchQuery({
        queryKey: ruleLibraryKeys.groupFull(groupId),
        queryFn: () => dmsService.fetchGlobalRuleGroupFull(client, groupId),
        staleTime: RULE_LIBRARY_DETAIL_STALE_MS,
      });
      return full;
    },
    [client, dmsService, queryClient]
  );

  const getCachedGroupFull = useCallback(
    (groupId: string) =>
      queryClient.getQueryData<RuleGroup | null | undefined>(ruleLibraryKeys.groupFull(groupId)) ??
      null,
    [queryClient]
  );

  const allGroupsForBundle = useMemo(() => {
    const byId = new Map<string, RuleGroup>(
      groupStubs.map((stub) => [
        stub.id,
        { id: stub.id, name: stub.name, rules: [], isGlobal: true },
      ])
    );
    for (const g of spreadsheetImportGroupsOverlay ?? []) {
      byId.set(g.id, g);
    }
    return [...byId.values()];
  }, [groupStubs, spreadsheetImportGroupsOverlay]);

  const isLoading = groupsLoading || bundlesLoading;
  const error = groupsError || bundlesError;

  const bundles = useMemo(() => sortByNameThenId(bundleStubs), [bundleStubs]);
  const groups = useMemo(() => sortByNameThenId(groupStubs), [groupStubs]);

  const filteredGroups = search.trim()
    ? groups.filter((g) => g.name.toLowerCase().includes(search.trim().toLowerCase()))
    : groups;

  const filteredBundles = search.trim()
    ? bundles.filter((b) => b.name.toLowerCase().includes(search.trim().toLowerCase()))
    : bundles;

  const handleSaveGlobal = useCallback(
    async (group: RuleGroup) => {
      const savedGroup = { ...group, isGlobal: true as const };
      const isNew = !groupStubs.some((g) => g.id === group.id);
      try {
        await dmsService.saveGlobalRuleGroup(client, savedGroup);
      } catch (error) {
        toast?.showToast({
          title: `Couldn't save rule group "${group.name}"`,
          message: errorMessage(error),
          variant: "error",
        });
        throw error;
      }
      queryClient.setQueryData(ruleLibraryKeys.groupFull(group.id), savedGroup);
      void invalidateRuleLibraryStubs(queryClient);
      setEditingGroup(null);
      toast?.showToast({
        title: `${isNew ? "Created" : "Saved"} rule group "${group.name}"`,
        variant: "success",
      });
    },
    [client, dmsService, groupStubs, queryClient, setEditingGroup, toast]
  );

  const handleDelete = useCallback(
    async (id: string) => {
      const groupName = groupStubs.find((g: { id: string; name: string }) => g.id === id)?.name;
      try {
        await dmsService.deleteGlobalRuleGroup(client, id, []);
      } catch (error) {
        toast?.showToast({
          title: groupName
            ? `Couldn't delete rule group "${groupName}"`
            : "Couldn't delete the rule group",
          message: errorMessage(error),
          variant: "error",
        });
        throw error;
      }
      queryClient.removeQueries({ queryKey: ruleLibraryKeys.groupFull(id), exact: true });
      void invalidateRuleLibraryStubs(queryClient);
      toast?.showToast({
        title: groupName ? `Deleted rule group "${groupName}"` : "Rule group deleted",
        variant: "delete",
      });
    },
    [client, dmsService, groupStubs, queryClient, toast]
  );

  const handleSaveBundle = useCallback(
    async (bundle: RuleBundle) => {
      const isNew = !bundleStubs.some((b) => b.id === bundle.id);
      try {
        await dmsService.saveGlobalRuleBundle(
          client,
          { ...bundle, isGlobal: true },
          { allowRemoveAllMembers: true }
        );
      } catch (error) {
        toast?.showToast({
          title: `Couldn't save bundle "${bundle.name}"`,
          message: errorMessage(error),
          variant: "error",
        });
        throw error;
      }
      void invalidateRuleLibraryStubs(queryClient);
      void queryClient.invalidateQueries({
        queryKey: ruleLibraryKeys.bundleMembers(bundle.id),
        exact: true,
      });
      setSpreadsheetImportGroupsOverlay(null);
      setEditingBundle(null);
      toast?.showToast({
        title: `${isNew ? "Created" : "Saved"} bundle "${bundle.name}"`,
        variant: "success",
      });
    },
    [bundleStubs, client, dmsService, queryClient, setEditingBundle, toast]
  );

  const handleDeleteBundle = useCallback(
    async (id: string) => {
      const bundleName = bundleStubs.find((b: { id: string; name: string }) => b.id === id)?.name;
      try {
        await dmsService.deleteGlobalRuleBundle(client, id);
      } catch (error) {
        toast?.showToast({
          title: bundleName
            ? `Couldn't delete bundle "${bundleName}"`
            : "Couldn't delete the bundle",
          message: errorMessage(error),
          variant: "error",
        });
        throw error;
      }
      const removeDeleted = (old: Array<{ id: string }> | undefined) =>
        (old ?? []).filter((b) => b.id !== id);
      // Optimistic removal: hide deleted bundle immediately before refetch.
      queryClient.setQueryData(ruleLibraryKeys.bundleStubs(), removeDeleted);
      // Re-apply filter after the refetch settles — DMS eventual consistency can return the
      // deleted node in the immediate post-delete list response, overwriting the optimistic removal.
      await invalidateRuleLibraryStubs(queryClient);
      queryClient.setQueryData(ruleLibraryKeys.bundleStubs(), removeDeleted);
      queryClient.removeQueries({ queryKey: ruleLibraryKeys.bundleMembers(id), exact: true });
      toast?.showToast({
        title: bundleName ? `Deleted bundle "${bundleName}"` : "Bundle deleted",
        variant: "delete",
      });
    },
    [bundleStubs, client, dmsService, queryClient, toast]
  );

  const completeRulesSpreadsheetLoad = useCallback(
    async (file: File, sheetName: string, generation: number): Promise<SpreadsheetLoadResult> => {
      if (generation !== importLoadGenerationRef.current) {
        return { success: false, cancelled: true };
      }

      const validation = await validateRulesSpreadsheetSheet(file, sheetName);
      if (generation !== importLoadGenerationRef.current) {
        return { success: false, cancelled: true };
      }
      if (!validation.ok) {
        return { success: false, warnings: validation.warnings };
      }

      const parsed = await parseRulesSpreadsheet(file, { sheetName });
      if (generation !== importLoadGenerationRef.current) {
        return { success: false, cancelled: true };
      }
      // Row-level skip messages (N/A, blank thresholds) are not shown in UI — use confirm modal counts.
      setImportWarnings([]);

      const allTimeseries: CogniteTimeSeriesInstance[] = [];
      const tsView = resolvedAppView(appDmConfig, "Time Series");
      try {
        let nextCursor: string | undefined;
        do {
          if (generation !== importLoadGenerationRef.current) {
            return { success: false, cancelled: true };
          }
          const resp = await client.instances.list({
            instanceType: "node",
            sources: [
              {
                source: {
                  type: "view",
                  space: tsView.space,
                  externalId: tsView.externalId,
                  version: tsView.version,
                },
              },
            ],
            limit: 1000,
            cursor: nextCursor,
          } as Parameters<typeof client.instances.list>[0]);
          if (generation !== importLoadGenerationRef.current) {
            return { success: false, cancelled: true };
          }
          const page = resp.items.map((node) =>
            extractInstanceProps<CogniteTimeSeriesInstance>(node, tsView)
          );
          allTimeseries.push(...page);
          nextCursor = resp.nextCursor;
        } while (nextCursor);
      } catch {
        // proceed without TS matching — confirmation modal will show all rows as unmatched
      }

      if (generation !== importLoadGenerationRef.current) {
        return { success: false, cancelled: true };
      }

      const matched = matchCogniteTimeSeriesInstance(parsed.rows, allTimeseries);
      const sourceFileBaseName = stripExtension(file.name).trim() || "Imported rules";
      setImportConfirm({ parsed, matched, allTimeseries, tsView, sourceFileBaseName });
      return { success: true };
    },
    [appDmConfig, client]
  );

  const handleCancelSpreadsheetImport = useCallback(() => {
    importLoadGenerationRef.current += 1;
    setImportLoading(false);
    setImportSheetActionLoading(false);
    setImportSheetDialog(null);
    setImportConfirm(null);
    if (fileInputRef.current) fileInputRef.current.value = "";
  }, [fileInputRef]);

  const handleSpreadsheetImport = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    const generation = ++importLoadGenerationRef.current;
    setImportLoading(true);
    setImportWarnings([]);
    let shouldClearFileInput = true;
    try {
      const names = await listRulesSpreadsheetSheetNames(file);
      if (generation !== importLoadGenerationRef.current) return;
      if (names.length === 0) {
        setImportWarnings(["The spreadsheet has no worksheets."]);
        return;
      }
      if (names.length > 1) {
        shouldClearFileInput = false;
        setImportSheetDialog({
          file,
          sheetNames: names,
          selectedSheet: defaultRulesImportSheetName(names) ?? names[0]!,
          schemaError: null,
        });
        return;
      }
      const onlySheet = names[0]!;
      const result = await completeRulesSpreadsheetLoad(file, onlySheet, generation);
      if (!result.success) {
        if ("cancelled" in result) return;
        setImportWarnings(result.warnings);
      }
    } finally {
      if (generation === importLoadGenerationRef.current) {
        setImportLoading(false);
        if (shouldClearFileInput && fileInputRef.current) fileInputRef.current.value = "";
      }
    }
  };

  const handleImportSheetDialogContinue = async () => {
    if (!importSheetDialog) return;
    const generation = ++importLoadGenerationRef.current;
    setImportSheetActionLoading(true);
    setImportSheetDialog((d) => (d ? { ...d, schemaError: null } : d));
    const { file, selectedSheet } = importSheetDialog;
    let shouldCloseDialog = false;
    try {
      setImportLoading(true);
      const result = await completeRulesSpreadsheetLoad(file, selectedSheet, generation);
      if (!result.success) {
        if ("cancelled" in result) return;
        setImportSheetDialog((d) => (d ? { ...d, schemaError: result.warnings.join(" ") } : d));
        return;
      }
      shouldCloseDialog = true;
    } finally {
      if (generation === importLoadGenerationRef.current) {
        setImportLoading(false);
        setImportSheetActionLoading(false);
        if (shouldCloseDialog) {
          setImportSheetDialog(null);
          if (fileInputRef.current) fileInputRef.current.value = "";
        }
      }
    }
  };

  const handleImportSheetDialogCancel = () => {
    handleCancelSpreadsheetImport();
  };

  const handleConfirmImport = async (
    overrides: Map<number, CogniteTimeSeriesInstance>,
    removals: Map<number, Set<string>>
  ) => {
    if (!importConfirm) return;
    setImportConfirmLoading(true);
    try {
      const { matched, tsView: tsViewRef, sourceFileBaseName } = importConfirm;

      // Phase 1: group MatchedRows by threshold identity (rule id + component + min/max/range).
      const rowsByKey = new Map<string, { rows: typeof matched; tags: string[] }>();
      for (let i = 0; i < matched.length; i += 1) {
        const m = matched[i]!;
        let tagExtIds: string[];

        if (overrides.has(i)) {
          const ext = overrides.get(i)!.externalId;
          tagExtIds = ext ? [ext] : [];
        } else if (m.matchAmbiguous && m.matchedTsCandidates.length > 0) {
          const removed = removals.get(i);
          tagExtIds = m.matchedTsCandidates
            .filter((c) => c.externalId && !removed?.has(c.externalId))
            .map((c) => c.externalId);
        } else if (m.matchedTs?.externalId) {
          tagExtIds = [m.matchedTs.externalId];
        } else if (m.singleTag) {
          tagExtIds = [m.singleTag];
        } else {
          tagExtIds = [];
        }

        const keyFromTs = tagExtIds[0] ?? m.singleTag ?? "";
        const key = m.ruleId
          ? m.rowType === "range"
            ? `${m.ruleId}::${m.component ?? ""}::range::${m.minValue ?? ""}::${m.maxValue ?? ""}`
            : `${m.ruleId}::${m.component ?? ""}::${m.rowType}::${m.minValue ?? m.maxValue ?? m.value ?? ""}`
          : keyFromTs;
        if (!rowsByKey.has(key)) rowsByKey.set(key, { rows: [], tags: [] });
        const bucket = rowsByKey.get(key)!;
        bucket.rows.push(m);
        for (const extId of tagExtIds) {
          if (extId && !bucket.tags.includes(extId)) bucket.tags.push(extId);
        }
      }

      const propertyBinding = [
        {
          space: tsViewRef.space,
          view: tsViewRef.externalId,
          version: tsViewRef.version,
          property: "latest_value",
          extractor: "CURRENT_VALUE" as const,
        },
      ];

      const buildRuleMeta = (m: (typeof matched)[number]): Record<string, string> => {
        const ruleMeta: Record<string, string> = {};
        if (m.description) ruleMeta.description = m.description;
        if (m.reason) ruleMeta.basis = m.reason;
        if (m.reference) ruleMeta.documentReference = m.reference;
        if (m.component) ruleMeta.component = m.component;
        if (m.units) ruleMeta.units = m.units;
        return ruleMeta;
      };

      const pushRulePair = (
        rules: RuleGroup["rules"],
        seenExpressions: Set<string>,
        m: (typeof matched)[number],
        breachExpression: string,
        safeExpression: string
      ) => {
        const { breachName, withinName } = spreadsheetImportRuleNames(m.rowType);
        if (!seenExpressions.has(breachExpression)) {
          seenExpressions.add(breachExpression);
          const ruleMeta = buildRuleMeta(m);
          rules.push({
            id: uuid(),
            type: "single",
            name: breachName,
            expression: breachExpression,
            output: {
              fill: "#ef4444",
              stroke: "#b91c1c",
            },
            propertyBinding,
            ...(Object.keys(ruleMeta).length > 0 ? { metadata: ruleMeta } : {}),
          });
        }
        if (!seenExpressions.has(safeExpression)) {
          seenExpressions.add(safeExpression);
          rules.push({
            id: uuid(),
            type: "single",
            name: withinName,
            expression: safeExpression,
            output: {
              fill: "#22c55e",
              stroke: "#15803d",
            },
            propertyBinding,
          });
        }
      };

      // Phase 2: build one RuleGroup per key, deduplicating rules by expression.
      const groups: RuleGroup[] = [];
      for (const [key, { rows, tags }] of rowsByKey) {
        const first = rows[0];
        const seenExpressions = new Set<string>();
        const rules: RuleGroup["rules"] = [];

        for (const m of rows) {
          if (m.rowType === "range") {
            const min = m.minValue;
            const max = m.maxValue;
            if (min === undefined || max === undefined) continue;
            pushRulePair(
              rules,
              seenExpressions,
              m,
              `latest_value < ${min} || latest_value > ${max}`,
              `latest_value >= ${min} && latest_value <= ${max}`
            );
          } else if (m.rowType === "min") {
            const threshold = m.minValue ?? m.value;
            if (threshold === undefined) continue;
            pushRulePair(
              rules,
              seenExpressions,
              m,
              `latest_value < ${threshold}`,
              `latest_value >= ${threshold}`
            );
          } else {
            const threshold = m.maxValue ?? m.value;
            if (threshold === undefined) continue;
            pushRulePair(
              rules,
              seenExpressions,
              m,
              `latest_value > ${threshold}`,
              `latest_value <= ${threshold}`
            );
          }
        }

        const rangeLabel =
          first.rowType === "range" && first.minValue !== undefined && first.maxValue !== undefined
            ? `[${first.minValue}–${first.maxValue}]`
            : undefined;

        groups.push({
          id: uuid(),
          name: first.ruleId
            ? [first.ruleId, first.component, first.description, rangeLabel]
                .filter(Boolean)
                .join(" — ")
            : key,
          rules,
          isGlobal: true,
          tags,
        });
      }
      for (const group of groups) {
        await dmsService.saveGlobalRuleGroup(client, group);
      }

      if (groups.length > 0) {
        const newBundle: RuleBundle = {
          id: uuid(),
          name: sourceFileBaseName.trim() || "Imported rules",
          ruleGroupIds: groups.map((g) => g.id),
          isGlobal: true,
          bulkApply: true,
        };
        await dmsService.saveGlobalRuleBundle(client, newBundle, {
          allowRemoveAllMembers: true,
        });
        setSpreadsheetImportGroupsOverlay(groups);
        setEditingBundle(newBundle);
      }
      // The import rewrites groups and bundles, so their cached details are stale too.
      void invalidateRuleLibraryStubs(queryClient);
      void queryClient.invalidateQueries({ queryKey: ["rule-library", "groups", "full"] });
      void queryClient.invalidateQueries({ queryKey: ["rule-library", "bundles", "members"] });
      setImportConfirm(null);
      toast?.showToast({ title: `Imported "${sourceFileBaseName}"`, variant: "success" });
    } catch (error) {
      toast?.showToast({
        title: "Couldn't import the spreadsheet",
        message: errorMessage(error),
        variant: "error",
      });
    } finally {
      setImportConfirmLoading(false);
    }
  };

  const handleFetchRules = fetchGroupFullCached;
  /** The plain read: a row's own query wraps it, so it must not go through the query cache. */
  const loadGroupFull = useCallback(
    (groupId: string) => dmsService.fetchGlobalRuleGroupFull(client, groupId),
    [client, dmsService]
  );

  const handleFetchBundleMembers = useCallback(
    (bundleId: string) =>
      queryClient.fetchQuery({
        queryKey: ruleLibraryKeys.bundleMembers(bundleId),
        queryFn: () => dmsService.fetchBundleMemberGroupIds(client, bundleId),
        staleTime: RULE_LIBRARY_DETAIL_STALE_MS,
      }),
    [client, dmsService, queryClient]
  );

  const fetchBundleMemberGroupsThrottled = useCallback(
    async (groupIds: string[]) => {
      const results = await runWithPool(groupIds, 2, (id) => fetchGroupFullCached(id));
      return results.filter((g): g is RuleGroup => g != null);
    },
    [fetchGroupFullCached]
  );

  // ---- Multi-select helpers ------------------------------------------------
  const handleToggleGroupSelect = useCallback((id: string) => {
    setSelectedGroupIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }, []);

  const handleSelectAll = useCallback(() => {
    if (selectedGroupIds.size === filteredGroups.length) {
      setSelectedGroupIds(new Set());
    } else {
      setSelectedGroupIds(new Set(filteredGroups.map((g) => g.id)));
    }
  }, [selectedGroupIds.size, filteredGroups]);

  const handleClearSelection = useCallback(() => {
    setSelectedGroupIds(new Set());
    setBulkAction(null);
    setBulkDeleteConfirm(false);
  }, []);

  const handleBulkDelete = useCallback(async () => {
    setBulkDeleting(true);
    const deletedCount = selectedGroupIds.size;
    const singleName =
      deletedCount === 1
        ? groupStubs.find((g: { id: string; name: string }) => selectedGroupIds.has(g.id))?.name
        : undefined;
    try {
      await Promise.all(
        [...selectedGroupIds].map((id) => dmsService.deleteGlobalRuleGroup(client, id, []))
      );
      for (const id of selectedGroupIds) {
        queryClient.removeQueries({ queryKey: ruleLibraryKeys.groupFull(id), exact: true });
      }
      void invalidateRuleLibraryStubs(queryClient);
      setSelectedGroupIds(new Set());
      setBulkDeleteConfirm(false);
      toast?.showToast({
        title:
          deletedCount === 1
            ? singleName
              ? `Deleted "${singleName}"`
              : "Deleted 1 rule group"
            : `Deleted ${deletedCount} rule groups`,
        variant: "delete",
      });
    } catch (error) {
      // Some deletes may have gone through: reload the lists and the details.
      void invalidateRuleLibraryStubs(queryClient);
      void queryClient.invalidateQueries({ queryKey: ["rule-library", "groups", "full"] });
      toast?.showToast({
        title: "Couldn't delete the rule groups",
        message: errorMessage(error),
        variant: "error",
      });
    } finally {
      setBulkDeleting(false);
    }
  }, [client, dmsService, groupStubs, queryClient, selectedGroupIds, toast]);

  const handleBulkCreateBundle = useCallback(() => {
    const newBundle: RuleBundle = {
      id: uuid(),
      name: "New Bundle",
      ruleGroupIds: [...selectedGroupIds],
      isGlobal: true,
      bulkApply: true,
    };
    setEditingBundle(newBundle);
    setSelectedGroupIds(new Set());
  }, [selectedGroupIds, setEditingBundle]);

  const handleBulkAddToBundle = useCallback(
    async (bundleId: string) => {
      const bundle = bundleStubs.find(
        (b: { id: string; name: string; description?: string }) => b.id === bundleId
      );
      if (!bundle) {
        log.error(
          "handleBulkAddToBundle: bundle not found for id",
          bundleId,
          "stubs:",
          bundleStubs
        );
        return;
      }
      setBulkAddLoading(true);
      try {
        const existingIds = await dmsService.fetchBundleMemberGroupIds(client, bundleId);
        const addedCount = selectedGroupIds.size;
        const merged = [...new Set([...existingIds, ...Array.from(selectedGroupIds)])];
        await dmsService.saveGlobalRuleBundle(client, {
          id: bundle.id,
          name: bundle.name,
          description: bundle.description,
          ruleGroupIds: merged,
          isGlobal: true,
          bulkApply: true,
        });
        void invalidateRuleLibraryStubs(queryClient);
        void queryClient.invalidateQueries({
          queryKey: ruleLibraryKeys.bundleMembers(bundleId),
          exact: true,
        });
        setSelectedGroupIds(new Set());
        setBulkAction(null);
        toast?.showToast({
          title: `Added ${addedCount} rule ${addedCount === 1 ? "group" : "groups"} to "${bundle.name}"`,
          variant: "success",
        });
      } catch (err) {
        log.error("handleBulkAddToBundle failed", err);
        toast?.showToast({
          title: "Couldn't add to the bundle",
          message: errorMessage(err),
          variant: "error",
        });
      } finally {
        setBulkAddLoading(false);
      }
    },
    [client, dmsService, queryClient, bundleStubs, selectedGroupIds, toast]
  );

  return {
    search,
    setSearch,
    importLoading,
    importWarnings,
    setImportWarnings,
    importConfirm,
    setImportConfirm,
    importConfirmLoading,
    importSheetDialog,
    setImportSheetDialog,
    importSheetActionLoading,
    spreadsheetImportGroupsOverlay,
    setSpreadsheetImportGroupsOverlay,
    selectedGroupIds,
    setSelectedGroupIds,
    bulkAction,
    setBulkAction,
    bulkDeleting,
    bulkDeleteConfirm,
    setBulkDeleteConfirm,
    bulkAddLoading,
    groupStubs,
    groupsLoading,
    groupsError,
    bundleStubs,
    bundlesLoading,
    bundlesError,
    getCachedGroupFull,
    allGroupsForBundle,
    isLoading,
    error,
    bundles,
    groups,
    filteredGroups,
    filteredBundles,
    handleSaveGlobal,
    handleDelete,
    handleSaveBundle,
    handleDeleteBundle,
    completeRulesSpreadsheetLoad,
    handleSpreadsheetImport,
    handleImportSheetDialogContinue,
    handleImportSheetDialogCancel,
    handleCancelSpreadsheetImport,
    handleConfirmImport,
    handleFetchRules,
    loadGroupFull,
    handleFetchBundleMembers,
    fetchBundleMemberGroupsThrottled,
    handleToggleGroupSelect,
    handleSelectAll,
    handleClearSelection,
    handleBulkDelete,
    handleBulkCreateBundle,
    handleBulkAddToBundle,
  };
}
