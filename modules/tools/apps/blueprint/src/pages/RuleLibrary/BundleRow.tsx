import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { Button, Flex, Tooltip } from "@cognite/cogs.js";
import { useState } from "react";

import { ExpandableGroupRow } from "./ruleLibraryRowUi";

type BundleRowProps = {
  bundle: { id: string; name: string; description?: string };
  isSuperUser: boolean;
  fetchMembers: (bundleId: string) => Promise<string[]>;
  fetchMemberGroups: (groupIds: string[]) => Promise<RuleGroup[]>;
  onEdit: (bundle: RuleBundle) => void;
  onDelete: (id: string) => void;
};

export function BundleRow({
  bundle,
  isSuperUser,
  fetchMembers,
  fetchMemberGroups,
  onEdit,
  onDelete,
}: BundleRowProps) {
  const [expanded, setExpanded] = useState(false);
  const [memberGroups, setMemberGroups] = useState<RuleGroup[] | null>(null);
  const [memberCount, setMemberCount] = useState<number | null>(null);
  const [loading, setLoading] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState(false);
  const [deleting, setDeleting] = useState(false);
  // True when the last member read failed: the empty list on screen is not the bundle's real members.
  const [membersFailed, setMembersFailed] = useState(false);
  // The bundle's member ids as listed. Edit uses these, not the loaded groups: a group whose own read
  // failed is missing from memberGroups, and editing from that list would drop it on save.
  const [memberIds, setMemberIds] = useState<string[] | null>(null);
  const toast = useOptionalToast();

  const handleToggle = () => {
    const next = !expanded;
    setExpanded(next);
    if (next && !memberGroups) {
      setLoading(true);
      fetchMembers(bundle.id)
        .then(async (ids) => {
          setMemberCount(ids.length);
          setMemberIds(ids);
          const results = await fetchMemberGroups(ids);
          setMemberGroups(results);
          setMembersFailed(false);
        })
        .catch(() => {
          setMemberGroups([]);
          setMemberCount(0);
          setMemberIds(null);
          setMembersFailed(true);
        })
        .finally(() => setLoading(false));
    }
  };

  const groupCount = memberGroups ? memberGroups.length : memberCount;

  const handleDelete = async () => {
    setDeleting(true);
    try {
      await onDelete(bundle.id);
    } finally {
      setDeleting(false);
      setConfirmDelete(false);
    }
  };

  const handleEdit = async () => {
    let ruleGroupIds = membersFailed ? undefined : (memberIds ?? undefined);
    if (!ruleGroupIds) {
      try {
        ruleGroupIds = await fetchMembers(bundle.id);
        setMemberCount(ruleGroupIds.length);
      } catch {
        // Opening the editor with an empty list would let a save remove every member.
        toast?.showToast({
          title: "Couldn't load this bundle's rule groups",
          message: "Try again in a moment.",
          variant: "error",
        });
        return;
      }
    }
    onEdit({
      id: bundle.id,
      name: bundle.name,
      description: bundle.description,
      ruleGroupIds,
      isGlobal: true,
    });
  };

  return (
    <div className="overflow-hidden rounded-lg border border-gray-300 bg-white">
      {/* Bundle header — slightly different accent */}
      <div className="flex items-center gap-2 bg-gray-50 px-4 py-3">
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse" : "Expand bundle"}
          className={`flex h-6 w-6 shrink-0 cursor-pointer items-center justify-center rounded border-none bg-transparent p-0 text-gray-500 transition-transform duration-150 ${
            expanded ? "rotate-90" : "rotate-0"
          }`}
        >
          ▶
        </button>

        <button
          type="button"
          className="min-w-0 flex-1 cursor-pointer border-none bg-transparent p-0 text-left [font:inherit]"
          onClick={handleToggle}
        >
          <span
            className="line-clamp-2 break-words whitespace-normal text-[13px] font-bold tracking-[0.01em] text-gray-900"
            title={bundle.name}
          >
            {bundle.name}
          </span>
          {groupCount !== null && (
            <span className="ml-2 rounded-[10px] bg-gray-200 px-[7px] py-px text-[11px] text-gray-500">
              {groupCount} {groupCount === 1 ? "group" : "groups"}
            </span>
          )}
        </button>

        {isSuperUser && (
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
                <Button type="secondary" size="small" icon="Edit" onClick={handleEdit}>
                  Edit
                </Button>
                <Tooltip content="Delete">
                  <Button
                    type="ghost"
                    size="small"
                    icon="Delete"
                    onClick={() => setConfirmDelete(true)}
                    aria-label="Delete bundle"
                  />
                </Tooltip>
              </>
            )}
          </Flex>
        )}
      </div>

      {/* Expanded member groups */}
      {expanded && (
        <div className="border-t border-gray-200 px-4 pt-2 pb-3">
          {loading ? (
            <p className="m-0 text-[13px] italic text-gray-400">Loading groups…</p>
          ) : !memberGroups || memberGroups.length === 0 ? (
            <p className="m-0 text-[13px] italic text-gray-400">No rule groups in this bundle.</p>
          ) : (
            <div className="flex flex-col gap-1.5">
              {memberGroups.map((group) => (
                <ExpandableGroupRow
                  key={group.id}
                  name={group.name}
                  rules={group.rules ?? []}
                  ruleCount={(group.rules ?? []).length}
                  compact
                />
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
