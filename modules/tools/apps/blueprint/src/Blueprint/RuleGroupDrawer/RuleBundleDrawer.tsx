import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { RuleRow } from "@/pages/RuleLibrary/ruleLibraryRowUi";
import { Button, Flex, Select, Switch, Title, Tooltip } from "@cognite/cogs.js";
import { useMemo, useState } from "react";

import { EditableInput } from "./RuleGroupDrawer";
import { GroupScopeLine } from "./RuleGroupsDrawer";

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
    <div className="mb-2 overflow-hidden rounded-lg border border-gray-200 bg-gray-50">
      <div className="flex items-center gap-2 px-3 py-2.5">
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse conditions" : "Expand conditions"}
          aria-expanded={expanded}
          className={`flex h-6 w-6 shrink-0 cursor-pointer items-center justify-center rounded border-none bg-transparent p-0 text-gray-500 transition-transform duration-150 ${
            expanded ? "rotate-90" : "rotate-0"
          }`}
        >
          ▶
        </button>

        <button
          type="button"
          onClick={handleToggle}
          className="min-w-0 flex-1 cursor-pointer border-none bg-transparent p-0 text-left [font:inherit]"
        >
          <span className="text-sm font-medium text-gray-900" title={group.name}>
            {group.name}
          </span>
          {ruleCount !== null && (
            <span className="ml-2 rounded-[10px] bg-gray-100 px-[7px] py-px text-[11px] text-gray-500">
              {ruleCount} {ruleCount === 1 ? "rule" : "rules"}
            </span>
          )}
        </button>

        {hasEditAccess && (
          <Flex gap={8} alignItems="center" className="shrink-0">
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
        <div className="border-t border-gray-100 bg-[#fafafa] pt-2 pr-4 pb-3 pl-11">
          <div className="mb-2.5 border-b border-gray-200 pb-2.5">
            <GroupScopeLine group={scopeGroup} />
          </div>
          {loading ? (
            <p className="m-0 text-[13px] italic text-gray-400">Loading conditions…</p>
          ) : rules.length === 0 ? (
            <p className="m-0 text-[13px] italic text-gray-400">No conditions defined.</p>
          ) : (
            <div className="flex flex-col gap-1.5">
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
    <div className="mx-auto flex w-full max-w-[560px] flex-col px-3 pb-6">
      <Flex alignItems="center" justifyContent="space-between" className="py-4">
        <Tooltip content="Back">
          <Button type="ghost" icon="ArrowLeft" aria-label="Back" onClick={onBack} />
        </Tooltip>
        <Title level={3} className="!m-0 flex-1 text-center">
          <EditableInput
            value={bundle.name}
            onValueChange={(name) => onUpdate({ ...bundle, name })}
            pencilAriaLabel="Edit bundle name"
          />
        </Title>
        <span className="w-10" />
      </Flex>

      {isSuperUser && !libraryMode && (
        <Flex alignItems="center" justifyContent="space-between" gap={12} className="mt-4 min-w-0">
          <span className="min-w-0 flex-1 text-[13px] text-[var(--cogs-text-color-secondary)]">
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

      <span className="mt-5 mb-2 block text-[13px] font-semibold">Rule groups in bundle</span>
      {memberGroups.length === 0 && (
        <span className="text-[13px] opacity-70">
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
        <div className="mt-4">
          <span className="mb-1.5 block text-[13px]">Add existing rule group</span>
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
        <Button type="secondary" icon="Add" className="mt-4" onClick={onCreateNewRuleGroupInBundle}>
          Create new rule group
        </Button>
      )}

      <Flex justifyContent="center" gap={12} className="mt-6">
        <Button type="primary" onClick={onFinish}>
          Finish
        </Button>
      </Flex>
    </div>
  );
};
