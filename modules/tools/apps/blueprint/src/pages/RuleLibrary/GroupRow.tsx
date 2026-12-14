import { ruleNameLineClampStyle } from "@/Blueprint/RuleGroupDrawer/elements";
import type { RuleGroup } from "@/Blueprint/typings";
import { RULE_LIBRARY_DETAIL_STALE_MS, ruleLibraryKeys } from "@/pages/useRuleLibraryQueries";
import { Button, Flex, Tooltip } from "@cognite/cogs.js";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";

import { runLibraryDetailRead } from "./concurrency-limiter";
import { RuleRow, resolveColor } from "./ruleLibraryRowUi";

type GroupRowProps = {
  group: { id: string; name: string };
  isSuperUser: boolean;
  selected?: boolean;
  onToggleSelect?: (id: string) => void;
  /** Cached-or-fetch read, for the Edit button. */
  fetchRules: (id: string) => Promise<RuleGroup | null>;
  /** The plain read behind the row's own query (it must not go through the query cache). */
  loadRules: (id: string) => Promise<RuleGroup | null>;
  onEdit: (group: RuleGroup) => void;
  onDelete: (id: string) => void;
};

export function GroupRow({
  group,
  isSuperUser,
  selected,
  onToggleSelect,
  fetchRules,
  loadRules,
  onEdit,
  onDelete,
}: GroupRowProps) {
  const [expanded, setExpanded] = useState(false);
  const [editLoading, setEditLoading] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState(false);
  const [deleting, setDeleting] = useState(false);

  // Every row reads its own group (4 at a time page-wide), so the rule count and swatches show
  // without expanding and follow edits (a save writes the group into this cache entry).
  const detail = useQuery({
    queryKey: ruleLibraryKeys.groupFull(group.id),
    queryFn: async () => (await runLibraryDetailRead(() => loadRules(group.id))) ?? null,
    staleTime: RULE_LIBRARY_DETAIL_STALE_MS,
    retry: 1,
  });
  const resolvedGroup = detail.data ?? null;
  const loading = detail.isPending;

  const handleToggle = () => setExpanded((open) => !open);

  const rules = resolvedGroup?.rules ?? [];
  const ruleCount = resolvedGroup ? rules.length : null;

  const handleDelete = async () => {
    setDeleting(true);
    try {
      await onDelete(group.id);
    } finally {
      setDeleting(false);
      setConfirmDelete(false);
    }
  };

  return (
    <div
      style={{
        border: `1px solid ${selected ? "#93c5fd" : "#e5e7eb"}`,
        borderRadius: 8,
        background: selected ? "#eff6ff" : "white",
        overflow: "hidden",
      }}
    >
      {/* Header */}
      <div style={{ display: "flex", alignItems: "center", padding: "12px 16px", gap: 8 }}>
        {isSuperUser && onToggleSelect && (
          <input
            type="checkbox"
            checked={selected ?? false}
            onChange={() => onToggleSelect(group.id)}
            onClick={(e) => e.stopPropagation()}
            style={{ width: 15, height: 15, cursor: "pointer", flexShrink: 0 }}
            aria-label={`Select ${group.name}`}
          />
        )}
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse" : "Expand conditions"}
          style={{
            flexShrink: 0,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            width: 24,
            height: 24,
            background: "none",
            border: "none",
            cursor: "pointer",
            color: "#6b7280",
            transform: expanded ? "rotate(90deg)" : "rotate(0deg)",
            transition: "transform 150ms ease",
            borderRadius: 4,
            padding: 0,
          }}
        >
          ▶
        </button>

        <button
          type="button"
          style={{
            flex: "1 1 auto",
            minWidth: 0,
            cursor: "pointer",
            border: "none",
            background: "none",
            padding: 0,
            font: "inherit",
            textAlign: "left",
          }}
          onClick={handleToggle}
        >
          <span
            style={{
              fontSize: 14,
              fontWeight: 600,
              color: "#111827",
              ...ruleNameLineClampStyle,
            }}
            title={resolvedGroup?.name ?? group.name}
          >
            {resolvedGroup?.name ?? group.name}
          </span>
          {/* Fixed slots: the count and the swatches fill in without moving anything. */}
          <span
            className="ml-2 inline-flex min-w-16 align-middle"
            data-testid="group-count-slot"
            aria-busy={loading}
          >
            {ruleCount !== null && (
              <span className="rounded-full bg-gray-100 px-[7px] py-px text-[11px] text-gray-500">
                {ruleCount} {ruleCount === 1 ? "rule" : "rules"}
              </span>
            )}
          </span>
          <span
            className="ml-2 inline-flex min-w-36 items-center gap-[3px] align-middle"
            data-testid="group-swatch-slot"
          >
            {rules.slice(0, 8).map((r) => {
              const { fill, stroke } = resolveColor(r.output);
              return fill ? (
                <span
                  key={r.id}
                  title={r.expression}
                  data-testid="group-swatch"
                  className="inline-block size-3 shrink-0 rounded-[3px] border-2 border-solid"
                  style={{ background: fill, borderColor: stroke ?? fill }}
                />
              ) : null;
            })}
            {rules.length > 8 && (
              <span className="text-[10px] text-gray-400">+{rules.length - 8}</span>
            )}
          </span>
        </button>

        {isSuperUser && (
          <Flex gap={8} alignItems="center" style={{ flexShrink: 0 }}>
            {confirmDelete ? (
              <>
                <span style={{ fontSize: 12, color: "#b91c1c" }}>Delete?</span>
                <Button type="danger" size="small" loading={deleting} onClick={handleDelete}>
                  Yes
                </Button>
                <Button type="ghost" size="small" onClick={() => setConfirmDelete(false)}>
                  No
                </Button>
              </>
            ) : (
              <>
                <Button
                  type="secondary"
                  size="small"
                  icon="Edit"
                  loading={editLoading}
                  onClick={async () => {
                    setEditLoading(true);
                    try {
                      const full = (await fetchRules(group.id)) ??
                        resolvedGroup ?? {
                          id: group.id,
                          name: group.name,
                          rules: [],
                          isGlobal: true as const,
                        };
                      onEdit({
                        id: group.id,
                        name: full.name ?? group.name,
                        rules: full.rules ?? [],
                        isGlobal: true,
                        tags: full.tags,
                      });
                    } finally {
                      setEditLoading(false);
                    }
                  }}
                >
                  Edit
                </Button>
                <Tooltip content="Delete">
                  <Button
                    type="ghost"
                    size="small"
                    icon="Delete"
                    onClick={() => setConfirmDelete(true)}
                    aria-label="Delete"
                  />
                </Tooltip>
              </>
            )}
          </Flex>
        )}
      </div>

      {/* Expanded rules panel */}
      {expanded && (
        <div
          style={{
            borderTop: "1px solid #f3f4f6",
            background: "#fafafa",
            padding: "8px 16px 12px 48px",
          }}
        >
          {loading ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              Loading conditions…
            </p>
          ) : detail.isError ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              Couldn't load conditions.
            </p>
          ) : rules.length === 0 ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              No conditions defined.
            </p>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              {rules.map((rule, idx) => (
                <RuleRow key={rule.id} rule={rule} idx={idx} />
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
