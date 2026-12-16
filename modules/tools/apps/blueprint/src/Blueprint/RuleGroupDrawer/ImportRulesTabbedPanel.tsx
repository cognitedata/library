/**
 * ImportRulesTabbedPanel: Unified import interface with Rule Bundles and Rule Groups tabs.
 * No "Manage in Rule Library" for non-superusers (blueprint users should not manage global library).
 */

import { keepOnScreenOrder, sortByNameThenId } from "@/Blueprint/utils/list-order";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { invalidateRuleLibraryStubs, ruleLibraryKeys } from "@/pages/useRuleLibraryQueries";
import { Button, Flex, Input, Overline, Title, Tooltip } from "@cognite/cogs.js";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";

import { DrawerWrapper } from "./elements";

type LibraryRow = { id: string; name: string; tags?: string[]; ruleGroupIds?: string[] };

export type ImportRulesTabbedPanelProps = {
  blueprintExternalId: string;
  linkedGroupIds: string[];
  linkedBundleIds: string[];
  /** Lists every global group; the panel leaves out the linked ones itself. */
  listGlobalGroups: (
    bp: string,
    linked: string[]
  ) => Promise<Array<{ id: string; name: string; tags?: string[] }>>;
  listGlobalBundles: (
    bp: string,
    linked: string[]
  ) => Promise<Array<{ id: string; name: string; ruleGroupIds?: string[] }>>;
  /** Resolves once the import is confirmed saved; rejects when it could not be. */
  onImportGroup: (stub: { id: string; tags?: string[] }) => Promise<void>;
  onImportBundle: (bundleId: string, knownMemberGroupIds?: string[]) => Promise<void>;
  onClose: () => void;
};

type TabKind = "bundles" | "groups";

export const ImportRulesTabbedPanel = ({
  blueprintExternalId,
  linkedGroupIds,
  linkedBundleIds,
  listGlobalGroups,
  listGlobalBundles,
  onImportGroup,
  onImportBundle,
  onClose,
}: ImportRulesTabbedPanelProps) => {
  const queryClient = useQueryClient();
  const toast = useOptionalToast();
  const [activeTab, setActiveTab] = useState<TabKind>("bundles");
  const [search, setSearch] = useState("");
  const [busyId, setBusyId] = useState<string>();
  const [importError, setImportError] = useState<string>();
  // Rows whose import failed stay listed until the drawer has put them back (unlinked again).
  const [failedIds, setFailedIds] = useState<ReadonlySet<string>>(new Set());

  // The same lists as the Rule Library page, one cache entry each: the linked set is applied
  // below, so an import never switches the panel to another cache entry mid-click.
  const bundlesQuery = useQuery({
    queryKey: ruleLibraryKeys.bundleImportStubs(),
    queryFn: () => listGlobalBundles(blueprintExternalId, []),
    enabled: activeTab === "bundles",
  });
  const groupsQuery = useQuery({
    queryKey: ruleLibraryKeys.groupStubs(),
    queryFn: () => listGlobalGroups(blueprintExternalId, []),
    enabled: activeTab === "groups",
  });

  const linkedIds = useMemo(
    () => new Set(activeTab === "bundles" ? linkedBundleIds : linkedGroupIds),
    [activeTab, linkedBundleIds, linkedGroupIds]
  );
  // What each tab showed last, so a refetch or an import never reshuffles the rows.
  const shownOrderRef = useRef<Record<TabKind, Array<{ id: string }>>>({
    bundles: [],
    groups: [],
  });

  const rows = useMemo(() => {
    const q = search.trim().toLowerCase();
    const all: LibraryRow[] =
      activeTab === "bundles" ? bundlesQuery.data || [] : groupsQuery.data || [];
    // The row being imported (or that failed) stays until it is settled; the rest leave once linked.
    const open = all.filter((r) => !linkedIds.has(r.id) || r.id === busyId || failedIds.has(r.id));
    const ordered = keepOnScreenOrder(sortByNameThenId(open), shownOrderRef.current[activeTab]);
    return q ? ordered.filter((r) => r.name.toLowerCase().includes(q)) : [...ordered];
  }, [activeTab, bundlesQuery.data, groupsQuery.data, search, linkedIds, busyId, failedIds]);

  useEffect(() => {
    if (!search.trim()) shownOrderRef.current[activeTab] = rows;
  }, [activeTab, rows, search]);

  // A failed row is dropped from the pinned set once it is no longer linked (back to normal).
  useEffect(() => {
    setFailedIds((prev) => {
      const next = new Set([...prev].filter((id) => linkedIds.has(id)));
      return next.size === prev.size ? prev : next;
    });
  }, [linkedIds, failedIds]);

  const loading = activeTab === "bundles" ? bundlesQuery.isLoading : groupsQuery.isLoading;
  const error = activeTab === "bundles" ? bundlesQuery.error : groupsQuery.error;

  const handleImport = async (row: { id: string; name?: string; tags?: string[] }) => {
    if (busyId) return;
    setBusyId(row.id);
    setImportError(undefined);
    setFailedIds((prev) => {
      if (!prev.has(row.id)) return prev;
      const next = new Set(prev);
      next.delete(row.id);
      return next;
    });
    try {
      if (activeTab === "bundles") {
        const bundleRow = row as { id: string; ruleGroupIds?: string[] };
        await onImportBundle(
          bundleRow.id,
          bundleRow.ruleGroupIds?.length ? bundleRow.ruleGroupIds : undefined
        );
      } else {
        await onImportGroup({ id: row.id, tags: row.tags });
      }
      void invalidateRuleLibraryStubs(queryClient);
      toast?.showToast({
        title: row.name ? `Added "${row.name}" to this blueprint` : "Added to this blueprint",
        variant: "success",
        dedupeKey: `import-rules|${row.id}`,
      });
    } catch (e) {
      const what = activeTab === "bundles" ? "bundle" : "rule group";
      setFailedIds((prev) => new Set(prev).add(row.id));
      setImportError(
        `Could not import ${what}${e instanceof Error && e.message ? `: ${e.message}` : "."}`
      );
    } finally {
      setBusyId(undefined);
    }
  };

  return (
    <DrawerWrapper
      style={{
        padding: 0,
        display: "flex",
        flexDirection: "column",
        flex: 1,
        minHeight: 0,
        height: "100%",
        overflow: "hidden",
      }}
    >
      {/* Header */}
      <Flex
        alignItems="center"
        justifyContent="space-between"
        style={{ padding: "12px 16px", borderBottom: "1px solid #e5e7eb", flexShrink: 0 }}
      >
        <Title level={3} style={{ margin: 0 }}>
          Import Rules
        </Title>
        <Tooltip content="Close">
          <Button type="ghost" icon="Close" aria-label="Close" onClick={onClose} />
        </Tooltip>
      </Flex>

      {/* Tab bar */}
      <Flex style={{ padding: "0 16px", borderBottom: "1px solid #e5e7eb", gap: 0, flexShrink: 0 }}>
        {(["bundles", "groups"] as const).map((tab) => (
          <button
            key={tab}
            type="button"
            onClick={() => {
              setActiveTab(tab);
              setImportError(undefined);
            }}
            style={{
              padding: "8px 14px",
              fontSize: 13,
              fontWeight: activeTab === tab ? 600 : 400,
              color: activeTab === tab ? "#2563eb" : "#6b7280",
              background: "none",
              borderTop: "none",
              borderLeft: "none",
              borderRight: "none",
              borderBottomWidth: 2,
              borderBottomStyle: "solid",
              borderBottomColor: activeTab === tab ? "#2563eb" : "transparent",
              cursor: "pointer",
              textTransform: "capitalize",
            }}
          >
            {tab === "bundles" ? "Bundles" : "Groups"}
          </button>
        ))}
      </Flex>

      {/* Reserved status line: always rendered so an import error never moves the list */}
      <output
        className="block min-h-5 shrink-0 px-4 pt-1 text-xs text-destructive"
        aria-live="polite"
        data-testid="import-status-line"
      >
        {importError}
      </output>

      {/* Search */}
      <div style={{ padding: "12px 16px", flexShrink: 0 }}>
        <Overline level={2} style={{ display: "block", marginBottom: 8 }}>
          Search
        </Overline>
        <Input
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="Filter by name…"
        />
      </div>

      {/* List */}
      <div
        style={{
          padding: "0 16px 16px",
          flex: "1 1 auto",
          minHeight: 0,
          overflowY: "auto",
        }}
      >
        {loading && <span style={{ fontSize: 13, opacity: 0.7 }}>Loading…</span>}
        {error && (
          <span style={{ fontSize: 13, color: "#b91c1c" }}>
            Could not load library. Check your connection and permissions.
          </span>
        )}
        {!loading && !error && rows.length === 0 && (
          <span style={{ fontSize: 13, opacity: 0.7 }}>
            {activeTab === "bundles"
              ? "No global bundles available to import. Mark a bundle as shared in the Rule Library, save, then try again."
              : "No global rule groups available to import. Mark a group as shared in the Rule Library, save, then try again."}
          </span>
        )}
        {rows.map((row) => (
          <Flex
            key={row.id}
            alignItems="flex-start"
            justifyContent="space-between"
            gap={12}
            style={{
              padding: "10px 0",
              borderBottom: "1px solid #f3f4f6",
              minWidth: 0,
            }}
          >
            <div style={{ flex: "1 1 auto", minWidth: 0 }}>
              <div style={{ fontWeight: 600, fontSize: 14 }}>{row.name}</div>
            </div>

            <Button
              type="secondary"
              size="small"
              loading={busyId === row.id}
              busyLabel="Importing…"
              disabled={Boolean(busyId && busyId !== row.id)}
              onClick={() => handleImport(row)}
            >
              Import
            </Button>
          </Flex>
        ))}
      </div>
    </DrawerWrapper>
  );
};
