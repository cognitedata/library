import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import type { RuleBundle, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { Button, Flex, Select, Switch, Title, Tooltip } from "@cognite/cogs.js";
import { useMemo, useState } from "react";
import styled from "styled-components";

import { EditableInput } from "./RuleGroupDrawer";

const BundleMemberCard = styled.div`
  margin-bottom: 8px;
  border-radius: 8px;
  border: 1px solid #e5e7eb;
  background: #f9fafb;
  overflow: hidden;
`;

function resolveColor(output: RuleOutput | undefined): { fill?: string; stroke?: string } {
  if (!output) return {};
  return { fill: output.fill, stroke: output.stroke };
}

function BundleMemberScopeSummary({ group }: { group: RuleGroup }) {
  /** Rule-group `tags` are historian time series external IDs only — never asset ids. */
  const linkedTsExternalIds = (group.tags ?? []).map((t) => t.trim()).filter((t) => t.length > 0);
  const hasLinkedTs = linkedTsExternalIds.length > 0;

  return (
    <div
      style={{
        marginBottom: 10,
        paddingBottom: 10,
        borderBottom: "1px solid #e5e7eb",
        fontSize: 12,
      }}
    >
      <div style={{ marginBottom: 8 }}>
        <div style={{ fontWeight: 600, color: "#374151", marginBottom: 4 }}>Time series</div>
        {hasLinkedTs ? (
          <div style={{ display: "flex", flexWrap: "wrap", gap: 4 }}>
            {linkedTsExternalIds.map((externalId) => (
              <span
                key={externalId}
                title={externalId}
                style={{
                  maxWidth: "100%",
                  fontSize: 11,
                  fontFamily: "monospace",
                  background: "#e0e7ff",
                  color: "#1e3a8a",
                  borderRadius: 4,
                  padding: "2px 8px",
                  overflow: "hidden",
                  textOverflow: "ellipsis",
                  whiteSpace: "nowrap",
                }}
              >
                {externalId}
              </span>
            ))}
          </div>
        ) : (
          <span style={{ color: "#6b7280" }}>No linked time series tags.</span>
        )}
      </div>
      <div>
        <div style={{ fontWeight: 600, color: "#374151", marginBottom: 4 }}>Assets</div>
        {hasLinkedTs ? (
          <span style={{ color: "#6b7280", fontStyle: "italic" }}>
            Does not apply to asset shapes (time-series–scoped group).
          </span>
        ) : (
          <span style={{ color: "#6b7280" }}>
            Applies to asset shapes on a blueprint when imported.
          </span>
        )}
      </div>
    </div>
  );
}

function BundleRuleRow({ rule, idx }: { rule: RuleGroup["rules"][number]; idx: number }) {
  const { fill, stroke } = resolveColor(rule.output);
  return (
    <div style={{ display: "flex", alignItems: "center", gap: 10, fontSize: 12, minHeight: 24 }}>
      <span style={{ color: "#9ca3af", minWidth: 20, flexShrink: 0 }}>{idx + 1}.</span>
      {fill ? (
        <span
          title={`Fill: ${fill}${stroke ? ` / Outline: ${stroke}` : ""}`}
          style={{
            display: "inline-block",
            width: 12,
            height: 12,
            borderRadius: 3,
            background: fill,
            border: `2px solid ${stroke ?? fill}`,
            flexShrink: 0,
          }}
        />
      ) : null}
      <code
        style={{
          flex: "1 1 auto",
          fontFamily: "monospace",
          fontSize: 12,
          background: "#f3f4f6",
          borderRadius: 4,
          padding: "2px 8px",
          color: "#374151",
          whiteSpace: "pre-wrap",
          wordBreak: "break-all",
        }}
      >
        {rule.expression}
      </code>
      {rule.output?.text ? (
        <span style={{ fontSize: 11, color: "#6b7280", flexShrink: 0 }}>
          → "{rule.output.text}"
        </span>
      ) : null}
    </div>
  );
}

type BundleMemberGroupRowProps = {
  group: RuleGroup;
  hasEditAccess: boolean;
  fetchRuleGroup?: (groupId: string) => Promise<RuleGroup | null>;
  getCachedRuleGroup?: (groupId: string) => RuleGroup | null;
  onEditRuleGroupInBundle?: (group: RuleGroup) => void;
  onRemoveGroupFromBundle: (groupId: string) => void;
};

function BundleMemberGroupRow({
  group,
  hasEditAccess,
  fetchRuleGroup,
  getCachedRuleGroup,
  onEditRuleGroupInBundle,
  onRemoveGroupFromBundle,
}: BundleMemberGroupRowProps) {
  const [expanded, setExpanded] = useState(false);
  const [fetchedGroup, setFetchedGroup] = useState<RuleGroup | null>(null);
  const [loading, setLoading] = useState(false);
  const [editLoading, setEditLoading] = useState(false);

  const stubHasRules = (group.rules?.length ?? 0) > 0;
  const resolvedGroup =
    getCachedRuleGroup?.(group.id) ?? (stubHasRules ? group : null) ?? fetchedGroup;

  const handleToggle = () => {
    const next = !expanded;
    setExpanded(next);
    if (next && !resolvedGroup && fetchRuleGroup) {
      setLoading(true);
      fetchRuleGroup(group.id)
        .then((full) => {
          if (full) setFetchedGroup(full);
        })
        .catch(() => {
          /* silent */
        })
        .finally(() => setLoading(false));
    }
  };

  const rules = resolvedGroup?.rules ?? [];
  const ruleCount = resolvedGroup ? rules.length : null;
  const scopeGroup: RuleGroup = resolvedGroup ?? {
    ...group,
    rules: group.rules ?? [],
    tags: group.tags,
  };

  return (
    <BundleMemberCard>
      <div style={{ display: "flex", alignItems: "center", padding: "10px 12px", gap: 8 }}>
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse conditions" : "Expand conditions"}
          aria-expanded={expanded}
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
          onClick={handleToggle}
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
        >
          <span style={{ fontSize: 14, fontWeight: 500, color: "#111827" }} title={group.name}>
            {group.name}
          </span>
          {ruleCount !== null && (
            <span
              style={{
                marginLeft: 8,
                fontSize: 11,
                color: "#6b7280",
                background: "#f3f4f6",
                borderRadius: 10,
                padding: "1px 7px",
              }}
            >
              {ruleCount} {ruleCount === 1 ? "rule" : "rules"}
            </span>
          )}
        </button>

        {hasEditAccess && (
          <Flex gap={8} alignItems="center" style={{ flexShrink: 0 }}>
            {onEditRuleGroupInBundle ? (
              <Tooltip content="Edit">
                <Button
                  type="secondary"
                  size="small"
                  icon="Edit"
                  loading={editLoading}
                  aria-label={`Edit rule group ${group.name}`}
                  onClick={async () => {
                    setEditLoading(true);
                    try {
                      const full =
                        resolvedGroup ??
                        (fetchRuleGroup ? await fetchRuleGroup(group.id) : null) ??
                        group;
                      onEditRuleGroupInBundle({
                        id: group.id,
                        name: full.name ?? group.name,
                        rules: full.rules ?? [],
                        isGlobal: full.isGlobal ?? group.isGlobal,
                        tags: full.tags ?? group.tags,
                      });
                    } finally {
                      setEditLoading(false);
                    }
                  }}
                />
              </Tooltip>
            ) : null}
            <Tooltip content="Remove from bundle">
              <Button
                type="ghost-danger"
                size="small"
                icon="Delete"
                aria-label="Remove from bundle"
                onClick={() => onRemoveGroupFromBundle(group.id)}
              />
            </Tooltip>
          </Flex>
        )}
      </div>

      {expanded && (
        <div
          style={{
            borderTop: "1px solid #f3f4f6",
            background: "#fafafa",
            padding: "8px 16px 12px 44px",
          }}
        >
          <BundleMemberScopeSummary group={scopeGroup} />
          {loading ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              Loading conditions…
            </p>
          ) : rules.length === 0 ? (
            <p style={{ margin: 0, fontSize: 13, color: "#9ca3af", fontStyle: "italic" }}>
              No conditions defined.
            </p>
          ) : (
            <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
              {rules.map((rule, idx) => (
                <BundleRuleRow key={rule.id} rule={rule} idx={idx} />
              ))}
            </div>
          )}
        </div>
      )}
    </BundleMemberCard>
  );
}

export type RuleBundleDrawerProps = {
  bundle: RuleBundle;
  /** All rule groups on the blueprint (for add-existing dropdown) */
  allRuleGroups: RuleGroup[];
  hasEditAccess: boolean;
  onUpdate: (next: RuleBundle) => void;
  onBack: () => void;
  onRemoveGroupFromBundle: (groupId: string) => void;
  onAssignGroupToBundle: (groupId: string) => void;
  onCreateNewRuleGroupInBundle: () => void;
  /** Open the rule group editor for a member (rules, TS tags, etc.). */
  onEditRuleGroupInBundle?: (group: RuleGroup) => void;
  /** Rule Library: load full group on expand / edit. */
  fetchRuleGroup?: (groupId: string) => Promise<RuleGroup | null>;
  getCachedRuleGroup?: (groupId: string) => RuleGroup | null;
  onFinish: () => void;
  /** When true (Rule Library), hide "Available to all blueprints" — saves are always global. */
  libraryMode?: boolean;
};

export const RuleBundleDrawer = ({
  bundle,
  allRuleGroups,
  hasEditAccess,
  onUpdate,
  onBack,
  onRemoveGroupFromBundle,
  onAssignGroupToBundle,
  onCreateNewRuleGroupInBundle,
  onEditRuleGroupInBundle,
  fetchRuleGroup,
  getCachedRuleGroup,
  onFinish,
  libraryMode = false,
}: RuleBundleDrawerProps) => {
  const normalizedBundle = useMemo(() => normalizeRuleBundle(bundle), [bundle]);
  const isSuperUser = useIsSuperUser();

  const memberGroups = useMemo(
    () =>
      (bundle.ruleGroupIds || [])
        .map((id) => allRuleGroups.find((g) => g.id === id))
        .filter((g): g is RuleGroup => g != null)
        .map((g) => ({ ...g })),
    [bundle.ruleGroupIds, allRuleGroups]
  );

  const assignableOptions = useMemo(() => {
    const inBundle = new Set(bundle.ruleGroupIds || []);
    return allRuleGroups
      .filter((g) => !inBundle.has(g.id))
      .map((g) => ({ label: g.name, value: g.id }));
  }, [allRuleGroups, bundle.ruleGroupIds]);

  return (
    <div
      style={{
        display: "flex",
        flexDirection: "column",
        padding: "0 12px 24px",
        maxWidth: 560,
        width: "100%",
        margin: "0 auto",
      }}
    >
      <Flex alignItems="center" justifyContent="space-between" style={{ padding: "16px 0" }}>
        <Tooltip content="Back">
          <Button type="ghost" icon="ArrowLeft" aria-label="Back" onClick={onBack} />
        </Tooltip>
        <Title level={3} style={{ flex: 1, textAlign: "center", margin: 0 }}>
          <EditableInput
            value={bundle.name}
            onValueChange={(name) => onUpdate({ ...bundle, name })}
            pencilAriaLabel="Edit bundle name"
          />
        </Title>
        <span style={{ width: 40 }} />
      </Flex>

      {isSuperUser && !libraryMode && (
        <Flex
          alignItems="center"
          justifyContent="space-between"
          gap={12}
          style={{ marginTop: 16, minWidth: 0 }}
        >
          <span
            style={{
              flex: "1 1 auto",
              minWidth: 0,
              fontSize: 13,
              color: "var(--cogs-text-color-secondary)",
            }}
          >
            Available to all blueprints (shows in Import from library)
          </span>
          <DisabledReasonTooltip reason={!hasEditAccess && "View only"}>
            <Switch
              name="rule-bundle-is-global"
              size="small"
              checked={normalizedBundle.isGlobal}
              disabled={!hasEditAccess}
              onChange={(on) => onUpdate({ ...bundle, isGlobal: on })}
            />
          </DisabledReasonTooltip>
        </Flex>
      )}

      <span
        style={{
          display: "block",
          marginTop: 20,
          marginBottom: 8,
          fontWeight: 600,
          fontSize: 13,
        }}
      >
        Rule groups in bundle
      </span>
      {memberGroups.length === 0 && (
        <span style={{ fontSize: 13, opacity: 0.7 }}>
          No groups yet. Add an existing group or create a new one.
        </span>
      )}
      {memberGroups.map((g) => (
        <BundleMemberGroupRow
          key={g.id}
          group={g}
          hasEditAccess={hasEditAccess}
          fetchRuleGroup={fetchRuleGroup}
          getCachedRuleGroup={getCachedRuleGroup}
          onEditRuleGroupInBundle={onEditRuleGroupInBundle}
          onRemoveGroupFromBundle={onRemoveGroupFromBundle}
        />
      ))}

      {hasEditAccess && assignableOptions.length > 0 && (
        <div style={{ marginTop: 16 }}>
          <span style={{ display: "block", marginBottom: 6, fontSize: 13 }}>
            Add existing rule group
          </span>
          <Select<string>
            placeholder="Choose a group…"
            options={assignableOptions}
            onChange={(opt: { label: string; value: string } | null) => {
              if (opt?.value) onAssignGroupToBundle(opt.value);
            }}
          />
        </div>
      )}

      {hasEditAccess && (
        <Button
          type="secondary"
          icon="Add"
          style={{ marginTop: 16 }}
          onClick={onCreateNewRuleGroupInBundle}
        >
          Create new rule group
        </Button>
      )}

      <Flex justifyContent="center" gap={12} style={{ marginTop: 24 }}>
        <Button type="primary" onClick={onFinish}>
          Finish
        </Button>
      </Flex>
    </div>
  );
};
