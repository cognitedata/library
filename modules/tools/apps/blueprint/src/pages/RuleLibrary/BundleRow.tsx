import { ruleNameLineClampStyle } from "@/Blueprint/RuleGroupDrawer/elements";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { Button, Flex, Tooltip } from "@cognite/cogs.js";
import { useState } from "react";

import { RuleRow, resolveColor } from "./ruleLibraryRowUi";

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
    <div
      style={{
        border: "1px solid #d1d5db",
        borderRadius: 8,
        background: "white",
        overflow: "hidden",
      }}
    >
      {/* Bundle header — slightly different accent */}
      <div
        style={{
          display: "flex",
          alignItems: "center",
          padding: "12px 16px",
          gap: 8,
          background: "#f9fafb",
        }}
      >
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse" : "Expand bundle"}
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
              fontSize: 13,
              fontWeight: 700,
              color: "#111827",
              letterSpacing: "0.01em",
              ...ruleNameLineClampStyle,
            }}
            title={bundle.name}
          >
            {bundle.name}
          </span>
          {groupCount !== null && (
            <span
              style={{
                marginLeft: 8,
                fontSize: 11,
                color: "#6b7280",
                background: "#e5e7eb",
                borderRadius: 10,
                padding: "1px 7px",
              }}
            >
              {groupCount} {groupCount === 1 ? "group" : "groups"}
            </span>
          )}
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
        <div style={{ borderTop: "1px solid #e5e7eb", padding: "8px 16px 12px 16px" }}>
          {loading ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              Loading groups…
            </p>
          ) : !memberGroups || memberGroups.length === 0 ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              No rule groups in this bundle.
            </p>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              {memberGroups.map((group) => (
                <div
                  key={group.id}
                  style={{ border: "1px solid #e5e7eb", borderRadius: 6, overflow: "hidden" }}
                >
                  {/* Nested group header */}
                  <MemberGroupRow group={group} />
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// MemberGroupRow — collapsible group inside a bundle
// ---------------------------------------------------------------------------

function MemberGroupRow({ group }: { group: RuleGroup }) {
  const [expanded, setExpanded] = useState(false);
  const rules = group.rules ?? [];

  return (
    <>
      <button
        type="button"
        style={{
          display: "flex",
          alignItems: "center",
          width: "100%",
          padding: "8px 14px",
          gap: 8,
          cursor: "pointer",
          background: "#fafafa",
          border: "none",
          font: "inherit",
          textAlign: "left",
        }}
        onClick={() => setExpanded((v) => !v)}
      >
        <span
          style={{
            flexShrink: 0,
            fontSize: 10,
            color: "#6b7280",
            display: "inline-block",
            transform: expanded ? "rotate(90deg)" : "rotate(0deg)",
            transition: "transform 120ms ease",
          }}
        >
          ▶
        </span>
        <span
          style={{
            fontSize: 13,
            fontWeight: 600,
            color: "#374151",
            flex: "1 1 auto",
            minWidth: 0,
            ...ruleNameLineClampStyle,
          }}
          title={group.name}
        >
          {group.name}
        </span>
        <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
          {rules.length} {rules.length === 1 ? "rule" : "rules"}
        </span>
        {/* Color chips */}
        <span style={{ display: "inline-flex", gap: 3, flexShrink: 0 }}>
          {rules.slice(0, 6).map((r) => {
            const { fill, stroke } = resolveColor(r.output);
            return fill ? (
              <span
                key={r.id}
                title={r.expression}
                style={{
                  display: "inline-block",
                  width: 11,
                  height: 11,
                  borderRadius: 2,
                  background: fill,
                  border: `1.5px solid ${stroke ?? fill}`,
                  flexShrink: 0,
                }}
              />
            ) : null;
          })}
        </span>
      </button>
      {expanded && rules.length > 0 && (
        <div
          style={{
            padding: "6px 14px 10px 36px",
            borderTop: "1px solid #f3f4f6",
            display: "flex",
            flexDirection: "column",
            gap: 5,
          }}
        >
          {rules.map((rule, idx) => (
            <RuleRow key={rule.id} rule={rule} idx={idx} />
          ))}
        </div>
      )}
    </>
  );
}
