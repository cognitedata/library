import type { RuleGroup } from "@/Blueprint/typings";
import { RULE_LIBRARY_DETAIL_STALE_MS, ruleLibraryKeys } from "@/pages/useRuleLibraryQueries";
import { Button, Flex, Tooltip } from "@cognite/cogs.js";
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";

import { runLibraryDetailRead } from "./concurrency-limiter";
import { ExpandableGroupRow } from "./ruleLibraryRowUi";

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
    <ExpandableGroupRow
      name={resolvedGroup?.name ?? group.name}
      rules={rules}
      ruleCount={ruleCount}
      loading={loading}
      isError={detail.isError}
      selected={selected}
      leading={
        isSuperUser && onToggleSelect ? (
          <input
            type="checkbox"
            checked={selected ?? false}
            onChange={() => onToggleSelect(group.id)}
            onClick={(e) => e.stopPropagation()}
            className="h-[15px] w-[15px] shrink-0 cursor-pointer"
            aria-label={`Select ${group.name}`}
          />
        ) : undefined
      }
      actions={
        isSuperUser ? (
          <Flex gap={8} alignItems="center" className="shrink-0">
            {confirmDelete ? (
              <>
                <span className="text-xs text-red-700">Delete?</span>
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
        ) : undefined
      }
    />
  );
}
