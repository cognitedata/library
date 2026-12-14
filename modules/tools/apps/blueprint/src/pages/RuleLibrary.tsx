import { RuleBundleDrawer } from "@/Blueprint/RuleGroupDrawer/RuleBundleDrawer";
import { RuleGroupDrawer } from "@/Blueprint/RuleGroupDrawer/RuleGroupDrawer";
import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import { useRuleLibraryViewModel } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { Button, Flex, Input, Overline, Title } from "@cognite/cogs.js";
import { useRef, useState } from "react";
import { v4 as uuid } from "uuid";

import { BundleRow } from "./RuleLibrary/BundleRow";
import { GroupRow } from "./RuleLibrary/GroupRow";
import { ImportConfirmModal } from "./RuleLibrary/ImportConfirmModal";
import { ImportSheetDialog } from "./RuleLibrary/ImportSheetDialog";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function emptyGroup(name = "New Rule Group"): RuleGroup {
  return { id: uuid(), name, rules: [], isGlobal: true };
}

// ---------------------------------------------------------------------------
// Page
// ---------------------------------------------------------------------------

export function RuleLibraryPage() {
  const isSuperUser = useIsSuperUser();
  const [editingGroup, setEditingGroup] = useState<RuleGroup | null>(null);
  const [editingBundle, setEditingBundle] = useState<RuleBundle | null>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const vm = useRuleLibraryViewModel({ fileInputRef, setEditingGroup, setEditingBundle });
  const {
    search,
    setSearch,
    importLoading,
    importWarnings,
    setImportWarnings,
    importConfirm,
    importConfirmLoading,
    importSheetDialog,
    setImportSheetDialog,
    importSheetActionLoading,
    setSpreadsheetImportGroupsOverlay,
    selectedGroupIds,
    bulkAction,
    setBulkAction,
    bulkDeleting,
    bulkDeleteConfirm,
    setBulkDeleteConfirm,
    bulkAddLoading,
    bundleStubs,
    allGroupsForBundle,
    getCachedGroupFull,
    handleFetchRules,
    loadGroupFull,
    fetchBundleMemberGroupsThrottled,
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
    handleSpreadsheetImport,
    handleImportSheetDialogContinue,
    handleImportSheetDialogCancel,
    handleCancelSpreadsheetImport,
    handleConfirmImport,
    handleFetchBundleMembers,
    handleToggleGroupSelect,
    handleSelectAll,
    handleClearSelection,
    handleBulkDelete,
    handleBulkCreateBundle,
    handleBulkAddToBundle,
  } = vm;

  const exitGroupEditor = () => setEditingGroup(null);

  // ---- Group editing view --------------------------------------------------
  if (editingGroup) {
    const backLabel = editingBundle ? "← Back to bundle" : "← Back to Rule Library";
    return (
      <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px" }}>
        <button
          type="button"
          onClick={exitGroupEditor}
          style={{
            display: "inline-flex",
            alignItems: "center",
            gap: 6,
            marginBottom: 20,
            background: "none",
            border: "none",
            cursor: "pointer",
            fontSize: 13,
            color: "#6b7280",
          }}
        >
          {backLabel}
        </button>
        <RuleGroupDrawer
          ruleGroup={editingGroup}
          onUpdate={(next) => setEditingGroup(next)}
          onFinish={exitGroupEditor}
          onSaveGlobal={isSuperUser ? handleSaveGlobal : undefined}
          hasEditAccess={isSuperUser}
        />
      </div>
    );
  }

  // ---- Bundle editing view -------------------------------------------------
  if (editingBundle) {
    return (
      <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px" }}>
        <RuleBundleDrawer
          bundle={editingBundle}
          allRuleGroups={allGroupsForBundle}
          hasEditAccess={isSuperUser}
          libraryMode
          onUpdate={(next) => setEditingBundle(next)}
          onBack={() => {
            setSpreadsheetImportGroupsOverlay(null);
            setEditingBundle(null);
          }}
          onRemoveGroupFromBundle={(groupId) =>
            setEditingBundle((b) =>
              b ? { ...b, ruleGroupIds: b.ruleGroupIds.filter((id) => id !== groupId) } : b
            )
          }
          onAssignGroupToBundle={(groupId) =>
            setEditingBundle((b) =>
              b ? { ...b, ruleGroupIds: [...(b.ruleGroupIds ?? []), groupId] } : b
            )
          }
          onCreateNewRuleGroupInBundle={() => {
            const newGroup = emptyGroup();
            setEditingGroup(newGroup);
            setEditingBundle((b) =>
              b ? { ...b, ruleGroupIds: [...(b.ruleGroupIds ?? []), newGroup.id] } : b
            );
          }}
          fetchRuleGroup={handleFetchRules}
          getCachedRuleGroup={getCachedGroupFull}
          onEditRuleGroupInBundle={
            isSuperUser
              ? async (group) => {
                  const full = (await handleFetchRules(group.id)) ?? group;
                  setEditingGroup(full);
                }
              : undefined
          }
          onFinish={() => handleSaveBundle(editingBundle)}
        />
      </div>
    );
  }

  if (importSheetDialog) {
    return (
      <ImportSheetDialog
        {...importSheetDialog}
        actionLoading={importSheetActionLoading}
        onSheetChange={(sheet) =>
          setImportSheetDialog((d) => (d ? { ...d, selectedSheet: sheet, schemaError: null } : d))
        }
        onContinue={() => void handleImportSheetDialogContinue()}
        onCancel={handleImportSheetDialogCancel}
      />
    );
  }

  // ---- Import confirm modal -----------------------------------------------
  if (importConfirm) {
    return (
      <ImportConfirmModal
        state={importConfirm}
        onConfirm={handleConfirmImport}
        onCancel={handleCancelSpreadsheetImport}
        loading={importConfirmLoading}
      />
    );
  }

  // ---- List view -----------------------------------------------------------
  return (
    <div style={{ maxWidth: 1200, margin: "0 auto", padding: "32px 24px" }}>
      {/* Header */}
      <Flex alignItems="center" justifyContent="space-between" style={{ marginBottom: 24 }}>
        <div>
          <Title level={2} className="text-xl font-semibold">
            Rule Library
          </Title>
          <Overline level={2} style={{ color: "#6b7280", display: "block", marginTop: 4 }}>
            Global rule groups and bundles shared across all blueprints
          </Overline>
        </div>
        {isSuperUser && (
          <Flex gap={8}>
            <input
              ref={fileInputRef}
              type="file"
              accept=".xlsx,.xls,.csv"
              style={{ display: "none" }}
              onChange={handleSpreadsheetImport}
            />
            <Button
              type="ghost"
              icon="Upload"
              loading={importLoading}
              onClick={() => fileInputRef.current?.click()}
            >
              Import from Spreadsheet
            </Button>
            <Button type="primary" icon="Add" onClick={() => setEditingGroup(emptyGroup())}>
              New Rule Group
            </Button>
          </Flex>
        )}
      </Flex>

      {/* Import warnings */}
      {importWarnings.length > 0 && (
        <div
          style={{
            marginBottom: 16,
            padding: "10px 14px",
            background: "#fffbeb",
            border: "1px solid #fbbf24",
            borderRadius: 6,
          }}
        >
          {importWarnings.map((w, i) => (
            <p
              key={`import-warn|${importWarnings.slice(0, i + 1).join("|")}`}
              style={{ margin: "2px 0", fontSize: 12, color: "#92400e" }}
            >
              ⚠ {w}
            </p>
          ))}
          <button
            type="button"
            onClick={() => setImportWarnings([])}
            style={{
              fontSize: 11,
              color: "#9ca3af",
              background: "none",
              border: "none",
              cursor: "pointer",
              marginTop: 4,
            }}
          >
            Dismiss
          </button>
        </div>
      )}

      {/* Search */}
      <div style={{ marginBottom: 24 }}>
        <Input
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="Search rule groups and bundles…"
          width={480}
        />
      </div>

      {/* Loading / error states */}
      {isLoading && <p style={{ fontSize: 14, color: "#9ca3af", fontStyle: "italic" }}>Loading…</p>}
      {error && (
        <p style={{ fontSize: 14, color: "#b91c1c" }}>
          Failed to load the rule library. Check your CDF connection and permissions.
        </p>
      )}

      {!isLoading && !error && groups.length === 0 && bundles.length === 0 && (
        <div style={{ textAlign: "center", padding: "48px 24px", color: "#9ca3af" }}>
          <p style={{ fontSize: 14, margin: "0 0 8px" }}>No global rule groups or bundles yet.</p>
          {isSuperUser && (
            <p style={{ fontSize: 13, margin: 0 }}>
              Create a rule group or import from a spreadsheet to get started.
            </p>
          )}
        </div>
      )}

      {/* Bundles section */}
      {!isLoading && !error && filteredBundles.length > 0 && (
        <section style={{ marginBottom: 32 }}>
          <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 12 }}>
            <Title
              level={5}
              style={{
                margin: 0,
                fontSize: 13,
                color: "#374151",
                textTransform: "uppercase",
                letterSpacing: "0.05em",
              }}
            >
              Bundles
            </Title>
            <span style={{ fontSize: 11, color: "#9ca3af" }}>{filteredBundles.length}</span>
          </div>
          <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
            {filteredBundles.map((bundle) => (
              <BundleRow
                key={bundle.id}
                bundle={bundle}
                isSuperUser={isSuperUser}
                fetchMembers={handleFetchBundleMembers}
                fetchMemberGroups={fetchBundleMemberGroupsThrottled}
                onEdit={(b) => setEditingBundle(b)}
                onDelete={handleDeleteBundle}
              />
            ))}
          </div>
        </section>
      )}

      {/* Rule Groups section */}
      {!isLoading && !error && filteredGroups.length > 0 && (
        <section>
          {/* Section header with select-all */}
          <div style={{ display: "flex", alignItems: "center", gap: 8, marginBottom: 12 }}>
            {isSuperUser && (
              <input
                type="checkbox"
                title="Select all rule groups"
                checked={
                  filteredGroups.length > 0 && selectedGroupIds.size === filteredGroups.length
                }
                ref={(el) => {
                  if (el)
                    el.indeterminate =
                      selectedGroupIds.size > 0 && selectedGroupIds.size < filteredGroups.length;
                }}
                onChange={handleSelectAll}
                style={{ width: 15, height: 15, cursor: "pointer", flexShrink: 0 }}
              />
            )}
            <Title
              level={5}
              style={{
                margin: 0,
                fontSize: 13,
                color: "#374151",
                textTransform: "uppercase",
                letterSpacing: "0.05em",
              }}
            >
              Rule Groups
            </Title>
            <span style={{ fontSize: 11, color: "#9ca3af" }}>{filteredGroups.length}</span>
          </div>

          {/* Bulk action toolbar */}
          {isSuperUser && selectedGroupIds.size > 0 && (
            <div
              style={{
                display: "flex",
                alignItems: "center",
                gap: 10,
                marginBottom: 12,
                padding: "8px 14px",
                background: "#fff",
                border: "1px solid #e5e7eb",
                borderRadius: 8,
                boxShadow: "0 1px 2px rgba(0, 0, 0, 0.04)",
                flexWrap: "wrap",
              }}
            >
              <span
                style={{
                  fontSize: 12,
                  fontWeight: 600,
                  color: "#1d4ed8",
                  background: "#eff6ff",
                  border: "1px solid #bfdbfe",
                  borderRadius: 999,
                  padding: "3px 10px",
                  flexShrink: 0,
                }}
              >
                {selectedGroupIds.size} selected
              </span>
              <div style={{ flex: "1 1 auto" }} />
              <Button type="secondary" size="small" icon="Add" onClick={handleBulkCreateBundle}>
                Create New Bundle
              </Button>
              {bulkAction === "add-to-bundle" ? (
                <BundleSelector
                  bundles={bundleStubs}
                  loading={bulkAddLoading}
                  onSelect={handleBulkAddToBundle}
                  onCancel={() => setBulkAction(null)}
                />
              ) : (
                <Button
                  type="secondary"
                  size="small"
                  icon="Layers"
                  onClick={() => setBulkAction("add-to-bundle")}
                  disabled={bundleStubs.length === 0}
                  title={bundleStubs.length === 0 ? "No existing bundles" : undefined}
                >
                  Add to Bundle
                </Button>
              )}
              {bulkDeleteConfirm ? (
                <>
                  <span style={{ fontSize: 12, color: "#b91c1c", flexShrink: 0 }}>
                    Delete {selectedGroupIds.size} groups?
                  </span>
                  <Button
                    type="danger"
                    size="small"
                    loading={bulkDeleting}
                    onClick={handleBulkDelete}
                  >
                    Yes, delete
                  </Button>
                  <Button type="ghost" size="small" onClick={() => setBulkDeleteConfirm(false)}>
                    No
                  </Button>
                </>
              ) : (
                <Button
                  type="danger"
                  size="small"
                  icon="Delete"
                  onClick={() => setBulkDeleteConfirm(true)}
                >
                  Delete
                </Button>
              )}
              <Button type="ghost" size="small" onClick={handleClearSelection}>
                Clear
              </Button>
            </div>
          )}

          {search.trim() && filteredGroups.length === 0 && (
            <p style={{ fontSize: 14, color: "#9ca3af", fontStyle: "italic" }}>
              No groups match "{search}".
            </p>
          )}
          <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
            {filteredGroups.map((group) => (
              <GroupRow
                key={group.id}
                group={group}
                isSuperUser={isSuperUser}
                selected={selectedGroupIds.has(group.id)}
                onToggleSelect={handleToggleGroupSelect}
                fetchRules={handleFetchRules}
                loadRules={loadGroupFull}
                onEdit={(g) => setEditingGroup(g)}
                onDelete={handleDelete}
              />
            ))}
          </div>
        </section>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// BundleSelector — inline dropdown for picking a bundle in the bulk toolbar
// ---------------------------------------------------------------------------

function BundleSelector({
  bundles,
  loading,
  onSelect,
  onCancel,
}: {
  bundles: Array<{ id: string; name: string }>;
  loading?: boolean;
  onSelect: (bundleId: string) => Promise<void>;
  onCancel: () => void;
}) {
  const [value, setValue] = useState("");

  const handleChange = async (e: React.ChangeEvent<HTMLSelectElement>) => {
    const id = e.target.value;
    if (!id) return;
    setValue(id);
    await onSelect(id);
  };

  return (
    <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
      <select
        value={value}
        disabled={loading}
        className="text-xs px-2 py-1 border border-blue-300 dark:border-blue-700 rounded bg-white dark:bg-card text-blue-800 dark:text-blue-300 cursor-pointer disabled:bg-gray-100 dark:disabled:bg-gray-800 disabled:text-muted-foreground focus:outline-none focus:ring-2 focus:ring-blue-500/30 focus:border-blue-500"
        onChange={handleChange}
      >
        <option value="" disabled>
          {loading ? "Saving…" : "Pick a bundle…"}
        </option>
        {bundles.map((b) => (
          <option key={b.id} value={b.id}>
            {b.name}
          </option>
        ))}
      </select>
      {!loading && (
        <button
          type="button"
          onClick={onCancel}
          style={{
            background: "none",
            border: "none",
            cursor: "pointer",
            color: "#6b7280",
            fontSize: 13,
          }}
          aria-label="Cancel"
        >
          ×
        </button>
      )}
    </div>
  );
}
