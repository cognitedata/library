import { EmptyState } from "@/Blueprint/EmptyState";
import {
  isRuleScopeEditorAvailable,
  requestRuleScopeEdit,
} from "@/Blueprint/RuleGroupDrawer/rule-scope-bridge";
import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import {
  activeRuleBundlesSelector,
  activeRuleGroupsSelector,
  explicitSaveInProgressAtom,
} from "@/Blueprint/state";
import type { RuleBundle, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { sortByListOrder } from "@/Blueprint/utils/list-order";
import { konvaNodeRuleKey } from "@/Blueprint/utils/rule-shape-keys";
import { shapeLinkFromAttrs } from "@/Blueprint/utils/rule-targeting";
import { isRuleGroupEffectivelyOff } from "@/Blueprint/utils/rule-toggle-utils";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { selectedShapesAtom } from "@/ornate/state";
import { truthy } from "@/ornate/utils/types";
import { Button, Flex, Icon, Overline, Tooltip } from "@cognite/cogs.js";
import type { Node as KonvaNode } from "konva/lib/Node";
import { type ReactNode, useState } from "react";
import { useRecoilValue } from "recoil";

import { formatRuleExpressionLabel } from "@/Blueprint/utils/rule-expression-label";

import { latestRuleEvaluationAtom } from "../state";

import { RuleOutputPreview } from "./RuleOutputPreview";
import { RuleRow } from "./elements";
import {
  type ShapeGroupScopeAction,
  applicableGroupsForShape,
  shapeGroupScopeAction,
} from "./shape-rule-scope";

/** Shown for a group that evaluation skips: it is switched off, so no result will ever arrive. */
export const RULE_GROUP_OFF_TEXT = "Turned off. Switch it on in the Rules tab";
export const NO_APPLICABLE_GROUP_TEXT = "Every rule group that can apply here already does";

export type BaseRuleControlProps = {
  ruleGroups?: RuleGroup[];
  /**
   * Only used while no blueprint is open: whether a group is off is read from the open blueprint
   * itself, so it is the same answer as the Rules tab and evaluation give, in the same render.
   */
  ruleBundles?: RuleBundle[];
  shapeKey: string;
  shapeRuleGroupIds: string[];
  /** Canvas eval outputs for this shape — used when latestRuleEvaluation publish was skipped. */
  evalOutputs?: RuleOutput[];
  /**
   * The user may edit the blueprint: a single selected shape then gets "Apply a rule group…" and
   * "Remove from this group", which change the group's scope (or, for an unlinked shape, its
   * explicit assignment).
   */
  canEdit?: boolean;
};

type ScopeActions = {
  actionFor: (group: RuleGroup) => ShapeGroupScopeAction;
  footer: ReactNode;
};

export const BaseRuleControl: React.FC<BaseRuleControlProps> = ({
  ruleGroups,
  ruleBundles,
  shapeRuleGroupIds,
  shapeKey,
  evalOutputs,
  canEdit = false,
}) => {
  const latestRuleEvaluation = useRecoilValue(latestRuleEvaluationAtom);
  const activeRuleGroups = useRecoilValue(activeRuleGroupsSelector);
  const activeRuleBundles = useRecoilValue(activeRuleBundlesSelector);
  const selected = useRecoilValue(selectedShapesAtom);
  // In the order of the Rules tab, whatever order the groups were assigned in.
  const rulesOnShape = sortByListOrder([...new Set(shapeRuleGroupIds)], (id) => id, ruleGroups)
    .map((id) => ruleGroups?.find((set) => set.id === id))
    .filter(truthy);
  const isGroupOff = (group: RuleGroup): boolean =>
    isRuleGroupEffectivelyOff(
      activeRuleGroups?.find((g) => g.id === group.id) ?? group,
      activeRuleBundles ?? ruleBundles
    );

  const getOutputForRule = (ruleId: string) => {
    const fromEvalOutputs = evalOutputs?.find((o) => o.id === ruleId);
    if (fromEvalOutputs) return fromEvalOutputs;
    return latestRuleEvaluation
      ?.find((evl) => evl.shapeKey === shapeKey)
      ?.output.find((o) => o.id === ruleId);
  };

  const getRuleText = (ruleId: string) => {
    const ruleOutput = getOutputForRule(ruleId);
    if (!ruleOutput) {
      const group = rulesOnShape.find((r) => r.id === ruleId);
      return group && isGroupOff(group) ? RULE_GROUP_OFF_TEXT : "Awaiting evaluation...";
    }
    if (ruleOutput.error) {
      return ruleOutput.error;
    }

    const raw = getOutputForRule(ruleId)?.expression;
    return raw ? formatRuleExpressionLabel(raw) : undefined;
  };

  const getRuleIcon = (ruleId: string) => {
    const ruleOutput = getOutputForRule(ruleId);
    if (ruleOutput?.error) {
      return (
        <Tooltip content={ruleOutput.error}>
          <Icon type="Warning" className="mr-3" />
        </Tooltip>
      );
    }
    return <RuleOutputPreview output={getOutputForRule(ruleId)} />;
  };

  const renderRows = (scope?: ScopeActions) => (
    <>
      <Flex alignItems="center" style={{ padding: "4px 16px", marginTop: 12 }}>
        <Overline level={2}>Rules</Overline>
      </Flex>

      <EmptyState
        visible={rulesOnShape.length === 0}
        message={
          !ruleGroups || ruleGroups.length === 0
            ? "Create a rule group first, then add it to shapes"
            : "No rule groups assigned to this tag"
        }
        icon="Function"
      />
      {rulesOnShape?.map((r) => {
        const ruleOutput = getOutputForRule(r.id);
        const hasError = !!ruleOutput?.error;

        return (
          <RuleRow key={r.id}>
            {getRuleIcon(r.id)}
            <div title={hasError ? undefined : (getOutputForRule(r.id)?.expression ?? undefined)}>
              <div
                style={{
                  color: hasError ? "#ef4444" : "inherit",
                  fontSize: hasError ? "12px" : "inherit",
                  fontWeight: hasError ? "500" : "inherit",
                }}
              >
                {getRuleText(r.id)}
              </div>
              <div className="rule-name" title={r.name}>
                {r.name}
              </div>
              {scope ? <GroupScopeAction group={r} action={scope.actionFor(r)} /> : null}
            </div>
          </RuleRow>
        );
      })}
      {scope?.footer}
    </>
  );

  const node = canEdit && selected.length === 1 ? selected[0] : undefined;
  if (!node || !ruleGroups || ruleGroups.length === 0) return renderRows();
  return (
    <ShapeScopeActions
      node={node}
      shapeKey={shapeKey}
      ruleGroups={ruleGroups}
      ruleBundles={activeRuleBundles ?? ruleBundles}
      listedIds={rulesOnShape.map((g) => g.id)}
      render={renderRows}
    />
  );
};

/** The scope action of one listed group: its "Remove from this group", or why there is none. */
function GroupScopeAction({ group, action }: { group: RuleGroup; action: ShapeGroupScopeAction }) {
  if (action.type === "none") return null;
  if (action.type === "all") {
    return <div className="mt-1 text-xs text-gray-500">{action.label}</div>;
  }
  const reason = action.type === "blocked" ? action.reason : undefined;
  return (
    <div className="mt-1">
      <DisabledReasonTooltip reason={reason}>
        <Button
          type="ghost"
          size="small"
          aria-label={`Remove from ${group.name}`}
          disabled={Boolean(reason)}
          onClick={() => {
            if (action.type === "remove") requestRuleScopeEdit(action.edit);
          }}
        >
          Remove from this group
        </Button>
      </DisabledReasonTooltip>
    </div>
  );
}

/**
 * The scope side of the RULES section for one selected shape. It needs the views' kinds (which
 * groups can run on the shape) and the Rules drawer that saves the change, so it only renders for
 * editors with a single shape selected.
 */
function ShapeScopeActions({
  node,
  shapeKey,
  ruleGroups,
  ruleBundles,
  listedIds,
  render,
}: {
  node: KonvaNode;
  shapeKey: string;
  ruleGroups: RuleGroup[];
  ruleBundles?: RuleBundle[];
  listedIds: string[];
  render: (scope: ScopeActions) => ReactNode;
}) {
  const [picking, setPicking] = useState(false);
  const kinds = useRuleViewKinds(ruleGroups);
  const isSuperUser = useIsSuperUser();
  const saving = useRecoilValue(explicitSaveInProgressAtom);
  const link = shapeLinkFromAttrs(node.attrs as Record<string, unknown>);
  const nodeKey = konvaNodeRuleKey(node);
  // An explicit assignment may sit under the key the Inspector resolved or the node's own one.
  const shapeKeys = [...new Set([shapeKey, nodeKey].filter(Boolean))];
  const unavailable = saving
    ? "Saving…"
    : !isRuleScopeEditorAvailable()
      ? "Rule groups aren't ready yet"
      : undefined;

  const actionFor = (group: RuleGroup): ShapeGroupScopeAction => {
    const action = shapeGroupScopeAction(group, link, shapeKeys, {
      bundles: ruleBundles,
      isSuperUser,
    });
    return action.type === "remove" && unavailable
      ? { type: "blocked", reason: unavailable }
      : action;
  };

  const candidates = kinds
    ? applicableGroupsForShape(ruleGroups, link, nodeKey, listedIds, {
        bundles: ruleBundles,
        kinds,
        isSuperUser,
      })
    : [];
  const applyReason = unavailable ?? (kinds ? undefined : "Loading rule groups…");

  const footer = (
    <div className="flex flex-col gap-1.5 px-4 py-2">
      <div>
        <DisabledReasonTooltip reason={applyReason}>
          <Button
            type="secondary"
            size="small"
            icon="Add"
            iconPlacement="left"
            disabled={Boolean(applyReason)}
            aria-expanded={picking}
            onClick={() => setPicking((open) => !open)}
          >
            Apply a rule group…
          </Button>
        </DisabledReasonTooltip>
      </div>
      {picking && !applyReason ? (
        candidates.length === 0 ? (
          <p className="m-0 text-xs text-gray-500">{NO_APPLICABLE_GROUP_TEXT}</p>
        ) : (
          <ul className="m-0 flex list-none flex-col gap-1 p-0" aria-label="Rule groups to apply">
            {candidates.map(({ group, edit, blockedReason }) => (
              <li key={group.id}>
                <DisabledReasonTooltip reason={blockedReason}>
                  <Button
                    type="ghost"
                    size="small"
                    disabled={!edit}
                    onClick={() => {
                      if (edit && requestRuleScopeEdit(edit)) setPicking(false);
                    }}
                  >
                    {group.name}
                  </Button>
                </DisabledReasonTooltip>
              </li>
            ))}
          </ul>
        )
      ) : null}
    </div>
  );

  return <>{render({ actionFor, footer })}</>;
}
