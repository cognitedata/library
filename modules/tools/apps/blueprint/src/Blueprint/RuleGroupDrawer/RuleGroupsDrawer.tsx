import {
  latestRuleEvaluationAtom,
  ruleEvaluationFetchingAtom,
  ruleEvaluationRequestedAtom,
} from "@/Blueprint/Blueprint/state";
import {
  RULE_TOGGLE_CANVAS_VISIBLE_EVENT,
  SCHEDULE_RULE_STATE_EVAL_EVENT,
  computeRuleEnabledSig,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import { EmptyState } from "@/Blueprint/EmptyState";
import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useBlueprintAgentContext } from "@/Blueprint/agent/useBlueprintAgentContext";
import {
  RuleGroupModal,
  type RuleGroupModalApplyMeta,
} from "@/Blueprint/components/RuleGroupModal/RuleGroupModal";
import { RuleGroupScopeSummary } from "@/Blueprint/components/RuleGroupScopeEditor/RuleGroupScopeEditor";
import {
  type RuleGroupScopeChange,
  resourceDetailsFromShapes,
  scopeShapesFromExport,
  shapeRuleGroupsAfterScopeChange,
} from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { useCanEditBlueprint } from "@/Blueprint/hooks/useCanEditBlueprint";
import useSaveBlueprintMutation from "@/Blueprint/hooks/useMutation/useSaveBlueprintMutation";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import { useSelectedShapeForRules } from "@/Blueprint/hooks/useSelectedShapeForRules";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { isBlueprintSaveSkippedError } from "@/Blueprint/service/cdf-error-utils";
import {
  activeBlueprintAtom,
  drawerStructuralSavePendingRef,
  explicitSaveInProgressAtom,
  mirrorToggledGraphOntoPending,
  onDrawerStructuralSaveSuccessRef,
  pendingRuleGraphSnapshotRef,
  pendingToggleOnlyRef,
  resolvePendingRuleGraphForBlueprint,
  ruleLibraryImportLockAtom,
  skipSidebarPublishCountRef,
  structuralSaveEnableMergeRef,
} from "@/Blueprint/state";
import type { BlueprintDefinition, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import { mergeSuppressedDiagramAnnotationIdsIntoExport } from "@/Blueprint/utils/annotation-canvas";
import { pendingRuleGraphMatchesBlueprint } from "@/Blueprint/utils/blueprint-load-utils";
import { addShapeRuleGroupIds } from "@/Blueprint/utils/getBulkRuleGroupIds";
import { nextDisplayOrder } from "@/Blueprint/utils/list-order";
import { normalizeRuleBundle } from "@/Blueprint/utils/normalize-rule-bundle";
import { formatRuleLabel } from "@/Blueprint/utils/rule-expression-label";
import {
  mergeImportedRuleBundle,
  mergeImportedRuleGroups,
} from "@/Blueprint/utils/rule-import-merge";
import {
  bulkApplyGroupIds,
  deriveShapeRuleGroups,
  setRuleGroupScope,
} from "@/Blueprint/utils/rule-targeting";
import { ruleToggleScope, storeRuleToggles } from "@/Blueprint/utils/rule-toggle-storage";
import {
  addedRuleGroupAssignments,
  applyIndividualRuleToggle,
  computeGroupCheckedState,
  computeRuleSwitchChecked,
  reconcileToggleHierarchy,
} from "@/Blueprint/utils/rule-toggle-utils";
import { sanitizeShapesForSave } from "@/Blueprint/utils/save-robustness";
import { ConfirmDeleteDialog } from "@/components/ConfirmDeleteDialog";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { isMacPlatform } from "@/ornate/shortcuts/registry";
import { perfSpan } from "@/utils/perf";
import { Button, Flex, Icon, Overline, Switch, Title, Tooltip } from "@cognite/cogs.js";
import { memo, startTransition, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useRecoilCallback, useRecoilState, useRecoilValue, useSetRecoilState } from "recoil";
import { v4 as uuid } from "uuid";

import { ImportRulesTabbedPanel } from "./ImportRulesTabbedPanel";
import { RuleBindingIssueNote } from "./RuleBindingIssueNote";
import { RuleBundleDrawer } from "./RuleBundleDrawer";
import { sortRulesByPriority } from "./RuleGroupDrawer";
import { RuleStylePreview } from "./RuleStylePreview";
import {
  type RemovedRuleGroup,
  forgetRemovedRuleGroups,
  markRemovedRuleGroupsSaved,
  recordRemovedRuleGroups,
  removedRuleGroupIdSet,
  removedRuleGroupIdsAtom,
  withoutRemovedRuleGroups,
} from "./removed-rule-groups";
import { registerRuleScopeEditor, withExplicitAssignmentEdit } from "./rule-scope-bridge";
import type {
  BundleRowProps,
  DrawerActions,
  RuleScopeView,
  UngroupedGroupRowProps,
} from "./ruleGroupsDrawer.types";
import {
  StructuralSaveWaiters,
  drawerSaveStartSeq,
  pageChangeSeqSource,
  restoreRemovedRuleGraph,
  restoreRemovedRules,
  withdrawImportedRuleGraph,
} from "./structural-save";

/**
 * A drawer update to the active blueprint carries rule-graph changes only. The canvas fields
 * stay as they are in Recoil: the drawer's snapshot of them may predate later canvas edits.
 */
function withCanvasOf(
  prev: BlueprintDefinition | undefined,
  next: BlueprintDefinition
): BlueprintDefinition | undefined {
  if (!prev) return next;
  if (prev.externalId && next.externalId && prev.externalId !== next.externalId) return prev;
  return {
    ...next,
    ornateShapes: prev.ornateShapes,
    defaultStyleAttributesByOrnateShapeId: prev.defaultStyleAttributesByOrnateShapeId,
  };
}

/**
 * The rule groups and bundles of a structural change, applied to the active blueprint. Everything
 * else stays as Recoil has it, shape assignments included: the snapshot of them predates any link
 * made since.
 */
function withRuleGroupsAndBundlesOf(
  prev: BlueprintDefinition | undefined,
  next: BlueprintDefinition
): BlueprintDefinition | undefined {
  if (!prev) return next;
  if (prev.externalId && next.externalId && prev.externalId !== next.externalId) return prev;
  return { ...prev, ruleGroups: next.ruleGroups, ruleBundles: next.ruleBundles };
}

/**
 * A toggle's rule graph for the active blueprint. The canvas fields stay as they are in Recoil,
 * and so do the shape assignments other than the ones the toggle added: Recoil may hold edits
 * (a link made since) that the snapshot the toggle was built on does not.
 */
function withToggledRuleGraph(
  prev: BlueprintDefinition | undefined,
  toggled: BlueprintDefinition,
  assigned: Record<string, string[]>
): BlueprintDefinition | undefined {
  if (!prev) return prev;
  if (prev.externalId && toggled.externalId && prev.externalId !== toggled.externalId) return prev;
  let shapeRuleGroups = prev.shapeRuleGroups;
  for (const [shapeKey, ids] of Object.entries(assigned)) {
    shapeRuleGroups = addShapeRuleGroupIds(shapeRuleGroups ?? {}, shapeKey, ids);
  }
  return {
    ...prev,
    ruleGroups: toggled.ruleGroups,
    ruleBundles: toggled.ruleBundles,
    ...(shapeRuleGroups !== prev.shapeRuleGroups ? { shapeRuleGroups } : {}),
  };
}

/**
 * Isolated so latestRuleEvaluationAtom changes (every eval pass including 45s refetches)
 * only re-render this tiny component, not the 400+ node drawer.
 */
export const RuleEvalIssuesPanel = () => {
  const latestRuleEvaluation = useRecoilValue(latestRuleEvaluationAtom);
  const [isHidingIssues, setIsHidingIssues] = useState(false);
  const issues = latestRuleEvaluation?.flatMap((evl) => evl.errors);
  if ((issues || []).length === 0) return null;
  return (
    <div>
      <Flex
        alignItems="center"
        justifyContent="space-between"
        style={{ padding: "12px 16px", cursor: "pointer" }}
        onClick={() => setIsHidingIssues((h) => !h)}
      >
        <Overline level={2}>Issues</Overline>
        <Tooltip content={isHidingIssues ? "Show issues" : "Hide issues"}>
          <Button
            icon={isHidingIssues ? "EyeHide" : "EyeShow"}
            type="ghost"
            aria-label={isHidingIssues ? "Show issues" : "Hide issues"}
          />
        </Tooltip>
      </Flex>
      {!isHidingIssues &&
        [...new Set(issues)].map((issue) => (
          <Button
            key={issue}
            className="mb-2 block h-auto w-full rounded-md bg-[#fef2f2] px-3 py-2 text-left text-[13px] whitespace-pre-wrap text-[#991b1b]"
          >
            {issue} ({issues.filter((i) => i === issue).length})
          </Button>
        ))}
    </div>
  );
};

/**
 * Rule status shown in the "Manage Rules" title row: "Saving…" while a structural save locks the
 * switches, "Evaluating…" while rules run. Absolutely positioned, so it never moves the list.
 * Isolated so ruleEvaluationFetchingAtom changes only re-render this tiny component, not the
 * 400+ node drawer. UI only — the save trigger lives in EvalCompleteSaveTrigger.
 */
export const RuleStatus = ({ saving = false }: { saving?: boolean }) => {
  const isEvaluating = useRecoilValue(ruleEvaluationFetchingAtom);
  const isImporting = useRecoilValue(ruleLibraryImportLockAtom) > 0;
  const label = isImporting
    ? "Importing…"
    : saving
      ? "Saving…"
      : isEvaluating
        ? "Evaluating…"
        : undefined;
  if (!label) return null;
  return (
    <div
      className="pointer-events-none absolute right-4 top-6 flex items-center gap-1.5 text-xs text-muted-foreground"
      aria-live="polite"
      aria-busy="true"
    >
      <Icon type="Loader" size={12} />
      <span>{label}</span>
    </div>
  );
};

/** Small loader to the left of the switch that was just flipped, while rules evaluate. */
const SwitchEvalLoader = () => {
  const isEvaluating = useRecoilValue(ruleEvaluationFetchingAtom);
  if (!isEvaluating) return null;
  return (
    <span
      className="pointer-events-none absolute right-full top-1/2 mr-1 flex -translate-y-1/2 items-center"
      data-testid="switch-eval-loader"
      aria-hidden="true"
    >
      <Icon type="Loader" size={12} />
    </span>
  );
};

type SwitchSlotProps = {
  saving: boolean;
  /** This row's switch was the last one flipped; show a loader beside it while rules evaluate. */
  flipped?: boolean;
  /** Extra top margin used by rule rows. */
  offsetTop?: boolean;
  onPointerDownCapture?: React.PointerEventHandler<HTMLSpanElement>;
  children: React.ReactNode;
};

/** Wrapper around a rule switch: dimmed + "Saving…" tooltip while locked, loader while evaluating. */
const SwitchSlot = ({
  saving,
  flipped,
  offsetTop,
  onPointerDownCapture,
  children,
}: SwitchSlotProps) => (
  <DisabledReasonTooltip reason={saving && "Saving…"}>
    <span
      className={`relative inline-flex shrink-0 items-center${offsetTop ? " mt-0.5" : ""}`}
      style={{
        pointerEvents: saving ? "none" : undefined,
        opacity: saving ? 0.5 : undefined,
      }}
      onPointerDownCapture={onPointerDownCapture}
      // Cmd/Ctrl-click is handled on pointer-down (solo). Swallow the follow-up click, or the switch
      // flips straight back off once the solo state has rendered.
      onClickCapture={(e) => {
        if (onPointerDownCapture && (e.metaKey || e.ctrlKey)) {
          e.preventDefault();
          e.stopPropagation();
        }
      }}
    >
      {flipped && <SwitchEvalLoader />}
      {children}
    </span>
  </DisabledReasonTooltip>
);

/** The row's id (bundle, group or rule) that is being evaluated, if it belongs to this row. */
function ownedEvaluatingId(
  evaluatingId: string | undefined,
  ownIds: Iterable<string>
): string | undefined {
  if (!evaluatingId) return undefined;
  for (const id of ownIds) if (id === evaluatingId) return id;
  return undefined;
}

function bundleRowOwnIds(bundle: RuleBundle, groups: RuleGroup[]): string[] {
  const ids = [bundle.id];
  const gids = new Set(bundle.ruleGroupIds ?? []);
  for (const g of groups) {
    if (!gids.has(g.id)) continue;
    ids.push(g.id);
    for (const r of g.rules ?? []) ids.push(r.id);
  }
  return ids;
}

/**
 * Fires onEvalComplete when rule eval goes idle. Mounted at drawer root so it stays
 * alive when RuleGroupDrawer / RuleBundleDrawer sub-views open (banner unmounts there).
 */
export const EvalCompleteSaveTrigger = ({ onEvalComplete }: { onEvalComplete: () => void }) => {
  const isEvaluating = useRecoilValue(ruleEvaluationFetchingAtom);
  const isEvaluatingRef = useRef(isEvaluating);
  isEvaluatingRef.current = isEvaluating;
  const onEvalCompleteRef = useRef(onEvalComplete);
  onEvalCompleteRef.current = onEvalComplete;

  useEffect(() => {
    if (isEvaluating) return;
    const t = window.setTimeout(() => {
      if (!isEvaluatingRef.current) onEvalCompleteRef.current();
    }, 200);
    return () => window.clearTimeout(t);
  }, [isEvaluating]);

  return null;
};

const RULE_BUNDLE_SECTION_HELP =
  "A bundle groups related rule groups so you can enable, disable, or import them together. Turn on bulk apply to evaluate the bundle's rules on all matching shapes automatically.";

const RULE_GROUP_SECTION_HELP =
  "A rule group is a named set of conditional rules. When live data matches a rule's condition, its output (such as a fill color or alert badge) is applied to the shapes assigned to that group.";

function SectionHeaderLabel({
  label,
  help,
  ariaLabel,
}: {
  label: string;
  help: string;
  ariaLabel: string;
}) {
  return (
    <div className="inline-flex min-w-0 items-center gap-1">
      <span className="text-[11px] font-bold tracking-[0.06em] uppercase text-[#6b7280]">
        {label}
      </span>
      <Tooltip content={help} wrapped maxWidth={280}>
        <span
          role="img"
          aria-label={ariaLabel}
          className="inline-flex shrink-0 cursor-help items-center justify-center leading-none text-[var(--cogs-text-color-secondary,#6b7280)]"
        >
          <Icon type="Info" size={12} />
        </span>
      </Tooltip>
    </div>
  );
}

export function groupIdsInBundles(ruleBundles: RuleBundle[] | undefined): Set<string> {
  const s = new Set<string>();
  for (const b of ruleBundles || []) {
    for (const id of b.ruleGroupIds || []) {
      s.add(id);
    }
  }
  return s;
}

export function defaultNewRuleGroupName(existingRuleGroupCount: number): string {
  return `Rule Group ${existingRuleGroupCount + 1}`;
}

/** Remove one rule group id from every shape's assignment list. */
export function pruneRuleGroupIdFromShapeRuleGroups(
  shapeRuleGroups: Record<string, string[]>,
  ruleGroupId: string
): Record<string, string[]> {
  const next: Record<string, string[]> = {};
  for (const [shapeKey, ids] of Object.entries(shapeRuleGroups)) {
    const filtered = (ids || []).filter((id) => id !== ruleGroupId);
    if (filtered.length > 0) {
      next[shapeKey] = filtered;
    }
  }
  return next;
}

export function areBundleRowPropsEqual(prev: BundleRowProps, next: BundleRowProps): boolean {
  if (prev.bundle !== next.bundle) return false;
  if (prev.scopeView !== next.scopeView) return false;
  if (prev.isOpen !== next.isOpen) return false;
  if (prev.hasEditAccess !== next.hasEditAccess) return false;
  if (prev.explicitSaveInProgress !== next.explicitSaveInProgress) return false;
  if (prev.highlightedGroupId !== next.highlightedGroupId) return false;
  if (
    ownedEvaluatingId(prev.evaluatingId, bundleRowOwnIds(prev.bundle, prev.groups)) !==
    ownedEvaluatingId(next.evaluatingId, bundleRowOwnIds(next.bundle, next.groups))
  ) {
    return false;
  }
  if (prev.groups !== next.groups) {
    const gids = new Set(prev.bundle.ruleGroupIds ?? []);
    const prevGroups = prev.groups.filter((g) => gids.has(g.id));
    const nextGroups = next.groups.filter((g) => gids.has(g.id));
    if (prevGroups.length !== nextGroups.length) return false;
    for (let i = 0; i < prevGroups.length; i++) {
      if (prevGroups[i] !== nextGroups[i]) return false;
    }
  }
  const gids = new Set(prev.bundle.ruleGroupIds ?? []);
  for (const gid of gids) {
    if ((prev.openGroups[gid] !== false) !== (next.openGroups[gid] !== false)) return false;
  }
  return true;
}

export function areUngroupedGroupRowPropsEqual(
  prev: UngroupedGroupRowProps,
  next: UngroupedGroupRowProps
): boolean {
  if (prev.group !== next.group) return false;
  if (prev.scopeView !== next.scopeView) return false;
  if (prev.isOpen !== next.isOpen) return false;
  if (prev.hasEditAccess !== next.hasEditAccess) return false;
  if (prev.explicitSaveInProgress !== next.explicitSaveInProgress) return false;
  if (prev.highlightedGroupId !== next.highlightedGroupId) return false;
  if (
    ownedEvaluatingId(prev.evaluatingId, [
      prev.group.id,
      ...(prev.group.rules ?? []).map((r) => r.id),
    ]) !==
    ownedEvaluatingId(next.evaluatingId, [
      next.group.id,
      ...(next.group.rules ?? []).map((r) => r.id),
    ])
  ) {
    return false;
  }
  return true;
}

/** Imported groups with their tags written by `setRuleGroupScope` (trimmed, sorted, unique). */
function withImportedScope(groups: readonly RuleGroup[]): RuleGroup[] {
  return groups.map((group) => setRuleGroupScope(group, group.tags ?? []));
}

/** The group's saved scope under its name: "All time series", or the resources it is limited to. */
export function GroupScopeLine({
  group,
  scopeView,
}: { group: RuleGroup; scopeView?: RuleScopeView }) {
  return (
    <RuleGroupScopeSummary
      group={group}
      kinds={scopeView?.kinds}
      inBulkApplyBundle={scopeView?.bulkGroupIds.has(group.id)}
      names={scopeView?.names}
    />
  );
}

export const BundleRow = memo(
  ({
    bundle,
    groups,
    scopeView,
    isOpen,
    openGroups,
    hasEditAccess,
    explicitSaveInProgress,
    evaluatingId,
    highlightedGroupId,
    actionsRef,
  }: BundleRowProps) => {
    const bundleNorm = normalizeRuleBundle(bundle);
    const memberIds = bundle.ruleGroupIds || [];
    const resolvableMembers = memberIds
      .map((gid) => groups.find((x) => x.id === gid))
      .filter((x): x is RuleGroup => x != null);
    const bundleEnabled =
      resolvableMembers.length > 0
        ? resolvableMembers.some((g) => g.enabled !== false)
        : bundleNorm.enabled !== false;
    const a = actionsRef.current;
    return (
      <div className="mb-2">
        <div
          className={`flex min-w-0 flex-nowrap items-center gap-2 rounded-t-lg border border-gray-200 bg-gray-100 px-3 py-2.5 ${
            bundleEnabled ? "opacity-100" : "opacity-55"
          }`}
        >
          <Button
            type="ghost"
            size="small"
            icon={isOpen ? "ChevronDown" : "ChevronRight"}
            aria-label={isOpen ? "Collapse bundle" : "Expand bundle"}
            className="shrink-0"
            onClick={() => a.setOpenBundles((o) => ({ ...o, [bundle.id]: !isOpen }))}
          />
          <span
            title={bundle.name}
            className="line-clamp-2 min-w-0 flex-1 break-words whitespace-normal text-sm leading-tight font-semibold"
          >
            {bundle.name}
          </span>
          <div className="flex shrink-0 items-center gap-0.5">
            <SwitchSlot
              saving={explicitSaveInProgress}
              flipped={evaluatingId === bundle.id}
              onPointerDownCapture={(e) => {
                if (explicitSaveInProgress) {
                  e.preventDefault();
                  e.stopPropagation();
                  return;
                }
                if (e.metaKey || e.ctrlKey) {
                  e.preventDefault();
                  e.stopPropagation();
                  a.handleToggleBundle(bundle, e);
                }
              }}
            >
              <Switch
                name={`bundle-enabled-${bundle.id}`}
                size="small"
                checked={bundleEnabled}
                disabled={explicitSaveInProgress}
                aria-label={bundleEnabled ? "Disable bundle" : "Enable bundle"}
                onChange={(checked) => a.handleToggleBundleSwitch(bundle, checked)}
              />
            </SwitchSlot>
            {hasEditAccess && (
              <>
                <Tooltip content="Edit bundle">
                  <Button
                    size="small"
                    type="ghost"
                    icon="Edit"
                    aria-label="Edit bundle"
                    onClick={() => a.setSelectedBundleId(bundle.id)}
                  />
                </Tooltip>
                <Tooltip content="Remove bundle">
                  <Button
                    size="small"
                    type="ghost-danger"
                    icon="Delete"
                    aria-label="Remove bundle from blueprint"
                    onClick={() => a.requestDeleteBundle(bundle.id)}
                  />
                </Tooltip>
              </>
            )}
          </div>
        </div>
        {isOpen && (
          <div className="rounded-b-lg border border-t-0 border-gray-200 bg-[#fafafa] pt-2 pr-2 pb-3 pl-3">
            {(bundle.ruleGroupIds || []).map((gid) => {
              const g = groups.find((x) => x.id === gid);
              if (!g) return null;
              const gOpen = openGroups[g.id] !== false;
              const groupEnabled = g.enabled !== false;
              const effectiveGroupOff = !groupEnabled;
              const rules = sortRulesByPriority(g.rules || []);
              return (
                <div
                  key={g.id}
                  data-rule-group-id={g.id}
                  className={`mb-2 rounded-lg transition-colors duration-1000 ${
                    highlightedGroupId === g.id ? "rule-group--just-applied bg-green-500/25" : ""
                  }`}
                >
                  <div
                    className={`flex min-w-0 flex-nowrap items-start gap-2 rounded-t-md border border-gray-200 bg-white px-2.5 py-2 [&>div:first-of-type]:pt-[3px] ${
                      !groupEnabled ? "opacity-55" : "opacity-100"
                    }`}
                  >
                    <Button
                      type="ghost"
                      size="small"
                      icon={gOpen ? "ChevronDown" : "ChevronRight"}
                      aria-label={gOpen ? "Collapse group" : "Expand group"}
                      className="shrink-0"
                      onClick={() => a.setOpenGroups((o) => ({ ...o, [g.id]: !gOpen }))}
                    />
                    <div className="min-w-0 flex-1 overflow-hidden">
                      <span
                        title={g.name}
                        className="line-clamp-2 min-w-0 flex-none break-words whitespace-normal text-sm leading-tight font-medium"
                      >
                        {g.name}
                      </span>
                      <GroupScopeLine group={g} scopeView={scopeView} />
                    </div>
                    <div className="flex shrink-0 items-center gap-0.5">
                      <SwitchSlot
                        saving={explicitSaveInProgress}
                        flipped={evaluatingId === g.id}
                        onPointerDownCapture={(e) => {
                          if (explicitSaveInProgress) {
                            e.preventDefault();
                            e.stopPropagation();
                            return;
                          }
                          if (e.metaKey || e.ctrlKey) {
                            e.preventDefault();
                            e.stopPropagation();
                            a.handleToggleGroup(g, e, bundle);
                          }
                        }}
                      >
                        <Switch
                          name={`group-enabled-${g.id}`}
                          size="small"
                          checked={computeGroupCheckedState(g.enabled, bundleEnabled)}
                          disabled={explicitSaveInProgress}
                          aria-label={
                            computeGroupCheckedState(g.enabled, bundleEnabled)
                              ? "Disable group"
                              : "Enable group"
                          }
                          onChange={(checked) => a.handleToggleGroupSwitch(g, bundle, checked)}
                        />
                      </SwitchSlot>
                      {hasEditAccess && (
                        <>
                          <Tooltip content="Edit group">
                            <Button
                              size="small"
                              type="ghost"
                              icon="Edit"
                              aria-label="Edit rule group"
                              onClick={() => a.openRuleGroupModal(g.id)}
                            />
                          </Tooltip>
                          <Tooltip content="Remove group">
                            <Button
                              size="small"
                              type="ghost-danger"
                              icon="Delete"
                              aria-label="Remove rule group from blueprint"
                              onClick={() => a.requestDeleteRuleGroup(g)}
                            />
                          </Tooltip>
                        </>
                      )}
                    </div>
                  </div>
                  {gOpen && (
                    <div className="rounded-b-md border border-t-0 border-gray-200 bg-gray-50 pt-2 pr-2 pb-2.5 pl-3.5">
                      {rules.map((rule) => {
                        const ruleEnabled = rule.enabled !== false;
                        return (
                          <div
                            className="mb-1.5 flex min-w-0 items-start gap-2 pl-1 [&>*:first-child]:mt-0.5 [&>*:first-child]:shrink-0"
                            key={rule.id}
                            style={{
                              opacity: !ruleEnabled || effectiveGroupOff ? 0.55 : 1,
                            }}
                          >
                            <RuleStylePreview rule={rule} />
                            <div style={{ flex: 1, minWidth: 0 }}>
                              {rule.name?.trim() && (
                                <span
                                  style={{
                                    display: "block",
                                    fontWeight: 500,
                                    fontSize: 13,
                                    color: "#111827",
                                    lineHeight: 1.4,
                                  }}
                                >
                                  {rule.name}
                                </span>
                              )}
                              <span
                                className="min-w-0 flex-1 break-words text-[13px] leading-[1.45] text-gray-700 [overflow-wrap:anywhere]"
                                title={rule.expression}
                                style={{
                                  display: "block",
                                  fontSize: 12,
                                  color: "#6b7280",
                                  lineHeight: 1.4,
                                  overflow: "hidden",
                                  textOverflow: "ellipsis",
                                }}
                              >
                                {formatRuleLabel(rule.expression, rule.propertyBinding)}
                              </span>
                              <RuleBindingIssueNote
                                bindings={rule.propertyBinding}
                                ruleId={rule.id}
                              />
                            </div>
                            <SwitchSlot
                              saving={explicitSaveInProgress}
                              flipped={evaluatingId === rule.id}
                              offsetTop
                            >
                              <Switch
                                name={`rule-enabled-${rule.id}`}
                                size="small"
                                disabled={explicitSaveInProgress}
                                checked={computeRuleSwitchChecked({
                                  ruleEnabled: rule.enabled,
                                  groupEnabled: g.enabled,
                                  bundleEnabled,
                                })}
                                aria-label={
                                  !ruleEnabled || effectiveGroupOff ? "Enable rule" : "Disable rule"
                                }
                                onChange={(checked) =>
                                  a.handleToggleRuleSwitch(g, rule.id, checked, bundle)
                                }
                              />
                            </SwitchSlot>
                          </div>
                        );
                      })}
                      {hasEditAccess && (
                        <Button
                          size="small"
                          type="secondary"
                          style={{ marginTop: 8 }}
                          onClick={() => a.openRuleGroupModal(g.id)}
                        >
                          New rule
                        </Button>
                      )}
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>
    );
  },
  areBundleRowPropsEqual
);
BundleRow.displayName = "BundleRow";

export const UngroupedGroupRow = memo(
  ({
    group: r,
    scopeView,
    isOpen,
    hasEditAccess,
    explicitSaveInProgress,
    evaluatingId,
    highlightedGroupId,
    actionsRef,
  }: UngroupedGroupRowProps) => {
    const a = actionsRef.current;
    const rules = sortRulesByPriority(r.rules || []);
    const groupEnabled = r.enabled !== false;
    return (
      <div
        data-rule-group-id={r.id}
        className={`mb-2 rounded-lg transition-colors duration-1000 ${
          highlightedGroupId === r.id ? "rule-group--just-applied bg-green-500/25" : ""
        }`}
      >
        <div
          className={`flex min-w-0 flex-nowrap items-start gap-2 rounded-t-md border border-gray-200 bg-white px-2.5 py-2 [&>div:first-of-type]:pt-[3px] ${
            groupEnabled ? "opacity-100" : "opacity-55"
          }`}
        >
          <Button
            type="ghost"
            size="small"
            icon={isOpen ? "ChevronDown" : "ChevronRight"}
            aria-label={isOpen ? "Collapse group" : "Expand group"}
            className="shrink-0"
            onClick={() => a.setOpenGroups((o) => ({ ...o, [r.id]: !isOpen }))}
          />
          <div className="min-w-0 flex-1 overflow-hidden">
            <span
              title={r.name}
              className="line-clamp-2 min-w-0 flex-none break-words whitespace-normal text-sm leading-tight font-medium"
            >
              {r.name}
            </span>
            <GroupScopeLine group={r} scopeView={scopeView} />
          </div>
          <div className="flex shrink-0 items-center gap-0.5">
            <SwitchSlot
              saving={explicitSaveInProgress}
              flipped={evaluatingId === r.id}
              onPointerDownCapture={(e) => {
                if (explicitSaveInProgress) {
                  e.preventDefault();
                  e.stopPropagation();
                  return;
                }
                if (e.metaKey || e.ctrlKey) {
                  e.preventDefault();
                  e.stopPropagation();
                  a.handleToggleGroup(r, e);
                }
              }}
            >
              <Switch
                name={`group-enabled-${r.id}`}
                size="small"
                checked={groupEnabled}
                disabled={explicitSaveInProgress}
                aria-label={groupEnabled ? "Hide rule group" : "Show rule group"}
                onChange={(checked) => a.handleToggleGroupSwitch(r, undefined, checked)}
              />
            </SwitchSlot>
            {hasEditAccess && (
              <>
                <Tooltip content="Edit group">
                  <Button
                    size="small"
                    type="ghost"
                    icon="Edit"
                    aria-label="Edit rule group"
                    onClick={() => a.openRuleGroupModal(r.id)}
                  />
                </Tooltip>
                <Tooltip content="Remove group">
                  <Button
                    size="small"
                    type="ghost-danger"
                    icon="Delete"
                    aria-label="Remove rule group from blueprint"
                    onClick={() => a.requestDeleteRuleGroup(r)}
                  />
                </Tooltip>
              </>
            )}
          </div>
        </div>
        {isOpen && (
          <div className="rounded-b-md border border-t-0 border-gray-200 bg-gray-50 pt-2 pr-2 pb-2.5 pl-3.5">
            {rules.map((rule) => {
              const ruleEnabled = rule.enabled !== false;
              return (
                <div
                  className="mb-1.5 flex min-w-0 items-start gap-2 pl-1 [&>*:first-child]:mt-0.5 [&>*:first-child]:shrink-0"
                  key={rule.id}
                  style={{ opacity: !ruleEnabled || !groupEnabled ? 0.55 : 1 }}
                >
                  <RuleStylePreview rule={rule} />
                  <div style={{ flex: 1, minWidth: 0 }}>
                    {rule.name?.trim() && (
                      <span
                        style={{
                          display: "block",
                          fontWeight: 500,
                          fontSize: 13,
                          color: "#111827",
                          lineHeight: 1.4,
                        }}
                      >
                        {rule.name}
                      </span>
                    )}
                    <span
                      className="min-w-0 flex-1 break-words text-[13px] leading-[1.45] text-gray-700 [overflow-wrap:anywhere]"
                      title={rule.expression}
                      style={{
                        display: "block",
                        fontSize: 12,
                        color: "#6b7280",
                        lineHeight: 1.4,
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                      }}
                    >
                      {formatRuleLabel(rule.expression, rule.propertyBinding)}
                    </span>
                    <RuleBindingIssueNote bindings={rule.propertyBinding} ruleId={rule.id} />
                  </div>
                  <SwitchSlot
                    saving={explicitSaveInProgress}
                    flipped={evaluatingId === rule.id}
                    offsetTop
                  >
                    <Switch
                      name={`rule-enabled-${rule.id}`}
                      size="small"
                      disabled={explicitSaveInProgress}
                      checked={computeRuleSwitchChecked({
                        ruleEnabled: rule.enabled,
                        groupEnabled: r.enabled,
                      })}
                      aria-label={!ruleEnabled || !groupEnabled ? "Enable rule" : "Disable rule"}
                      onChange={(checked) => a.handleToggleRuleSwitch(r, rule.id, checked)}
                    />
                  </SwitchSlot>
                </div>
              );
            })}
            {hasEditAccess && (
              <Button
                size="small"
                type="secondary"
                style={{ marginTop: 8 }}
                onClick={() => a.openRuleGroupModal(r.id)}
              >
                New rule
              </Button>
            )}
          </div>
        )}
      </div>
    );
  },
  areUngroupedGroupRowPropsEqual
);
UngroupedGroupRow.displayName = "UngroupedGroupRow";

/**
 * What the Rules list needs to show each group's saved scope: the views' kinds, the bulk-apply
 * groups and the names the canvas has for the groups' resources. The same object is kept while
 * none of that changes, so the memoized rows don't re-render on every canvas edit.
 */
function useStableScopeView(
  ruleGroups: RuleGroup[],
  ruleBundles: RuleBundle[],
  ornateShapes: BlueprintDefinition["ornateShapes"] | undefined,
  kinds: RuleScopeView["kinds"]
): RuleScopeView {
  const previous = useRef<{ key: string; view: RuleScopeView } | null>(null);
  const taggedKey = [...new Set(ruleGroups.flatMap((g) => (g.tags ?? []).map((t) => t.trim())))]
    .sort()
    .join("|");
  // Walks the canvas export, so only when it or the tagged resources change.
  const names = useMemo(() => {
    const out = new Map<string, string | undefined>();
    if (!taggedKey) return out;
    const tagged = new Set(taggedKey.split("|"));
    const shapes = scopeShapesFromExport(ornateShapes);
    for (const [externalId, detail] of resourceDetailsFromShapes(shapes)) {
      if (tagged.has(externalId) && detail.name) out.set(externalId, detail.name);
    }
    return out;
  }, [ornateShapes, taggedKey]);
  const bulkGroupIds = bulkApplyGroupIds({ ruleBundles });
  const key = JSON.stringify([[...names].sort(), [...bulkGroupIds].sort()]);
  if (previous.current && previous.current.key === key && previous.current.view.kinds === kinds) {
    return previous.current.view;
  }
  const view: RuleScopeView = { kinds, names, bulkGroupIds };
  previous.current = { key, view };
  return view;
}

const RuleGroupsDrawerInner = () => {
  const { blueprintService, client, user } = useServiceContext();
  const { ornateViewer } = useBlueprintContext();
  const getLiveOrnateExport = useCallback(() => {
    const v = ornateViewer?.current;
    if (!v) return undefined;
    return v.export();
  }, [ornateViewer]);
  const { buildContextPreamble } = useBlueprintAgentContext();
  const blueprintAgentId = useBlueprintAgentId();

  type RuleGroupModalConfig = {
    draftGroup: RuleGroup;
    isNew: boolean;
    expandAi?: boolean;
    assignBundleId?: string;
  };

  const [ruleGroupModal, setRuleGroupModal] = useState<RuleGroupModalConfig | null>(null);
  const [highlightedGroupId, setHighlightedGroupId] = useState<string | undefined>();
  const highlightTimerRef = useRef<number | undefined>(undefined);

  const [blueprint, onUpdateBlueprint] = useRecoilState(activeBlueprintAtom);
  const setRuleLibraryImportLock = useSetRecoilState(ruleLibraryImportLockAtom);
  const explicitSaveInProgress = useRecoilValue(explicitSaveInProgressAtom);
  const setExplicitSaveInProgress = useSetRecoilState(explicitSaveInProgressAtom);
  const [selectedBundleId, setSelectedBundleId] = useState<string>();
  const [openBundles, setOpenBundles] = useState<Record<string, boolean>>({});
  const [openGroups, setOpenGroups] = useState<Record<string, boolean>>({});
  /** Switch last flipped by the user; its row shows a loader while rules evaluate. Cleared when idle. */
  const [evaluatingToggleId, setEvaluatingToggleId] = useState<string | undefined>();
  const setRuleEvaluationRequested = useSetRecoilState(ruleEvaluationRequestedAtom);
  const selectedShape = useSelectedShapeForRules();
  // Recoil is the one source of the on/off flags; a structural change still waiting for it
  // (pendingRuleGraphSnapshotRef, kept when the drawer closes) supplies the structure it lacks.
  const removedKey = blueprint?.externalId ?? "";
  const removedEntries = useRecoilValue(removedRuleGroupIdsAtom(removedKey));
  const removedGroupIds = useMemo(() => removedRuleGroupIdSet(removedEntries), [removedEntries]);
  const pendingOrRecoilGraph = resolvePendingRuleGraphForBlueprint(blueprint) ?? blueprint;
  // A group the user deleted stays out of the list until DMS agrees, whatever a save in flight or
  // a refetch that started earlier still carries.
  const ruleGraphBlueprint = useMemo(
    () => withoutRemovedRuleGroups(pendingOrRecoilGraph, removedGroupIds),
    [pendingOrRecoilGraph, removedGroupIds]
  );
  const ruleViewKinds = useRuleViewKinds(ruleGraphBlueprint?.ruleGroups);
  /** Read by memoized handlers, which must see the kinds that arrived after they were made. */
  const ruleViewKindsRef = useRef(ruleViewKinds);
  ruleViewKindsRef.current = ruleViewKinds;
  const scopeResolutionBlueprint = useMemo(() => {
    if (!ruleGraphBlueprint) return undefined;
    const liveShapes = getLiveOrnateExport();
    if (!liveShapes) return ruleGraphBlueprint;
    return { ...ruleGraphBlueprint, ornateShapes: liveShapes };
  }, [ruleGraphBlueprint, getLiveOrnateExport]);
  const ruleGroups = ruleGraphBlueprint?.ruleGroups || [];
  const ruleBundles = ruleGraphBlueprint?.ruleBundles || [];
  const scopeView = useStableScopeView(
    ruleGroups,
    ruleBundles,
    scopeResolutionBlueprint?.ornateShapes,
    ruleViewKinds
  );

  useEffect(() => {
    setEvaluatingToggleId(undefined);
    setSelectedBundleId(undefined);
  }, [blueprint?.externalId]);

  const triggerGroupHighlight = useCallback(
    (groupId: string) => {
      const bundle = ruleBundles.find((b) => (b.ruleGroupIds || []).includes(groupId));
      if (bundle) {
        setOpenBundles((o) => ({ ...o, [bundle.id]: true }));
      }
      setOpenGroups((o) => ({ ...o, [groupId]: true }));
      setHighlightedGroupId(groupId);
      if (highlightTimerRef.current) {
        window.clearTimeout(highlightTimerRef.current);
      }
      window.requestAnimationFrame(() => {
        document
          .querySelector(`[data-rule-group-id="${groupId}"]`)
          ?.scrollIntoView({ behavior: "smooth", block: "nearest" });
      });
      highlightTimerRef.current = window.setTimeout(() => {
        setHighlightedGroupId(undefined);
        highlightTimerRef.current = undefined;
      }, 1500);
    },
    [ruleBundles]
  );

  useEffect(() => {
    return () => {
      if (highlightTimerRef.current) {
        window.clearTimeout(highlightTimerRef.current);
      }
    };
  }, []);

  const missingBundleTimerRef = useRef<number | undefined>(undefined);
  useEffect(() => {
    if (missingBundleTimerRef.current) {
      window.clearTimeout(missingBundleTimerRef.current);
      missingBundleTimerRef.current = undefined;
    }
    if (selectedBundleId && !ruleBundles.some((b) => b.id === selectedBundleId)) {
      missingBundleTimerRef.current = window.setTimeout(() => {
        setSelectedBundleId(undefined);
      }, 800);
    }
    return () => {
      if (missingBundleTimerRef.current) {
        window.clearTimeout(missingBundleTimerRef.current);
        missingBundleTimerRef.current = undefined;
      }
    };
  }, [selectedBundleId, ruleBundles]);

  const hasEditAccess = useCanEditBlueprint(blueprint);
  /** The removed groups as they are right now (a render's `removedGroupIds` can be one change old). */
  const readRemovedGroupIds = useRecoilCallback(
    ({ snapshot }) =>
      (): ReadonlySet<string> =>
        removedRuleGroupIdSet(snapshot.getLoadable(removedRuleGroupIdsAtom(removedKey)).getValue()),
    [removedKey]
  );
  const updateRemovedGroups = useRecoilCallback(
    ({ set }) =>
      (change: (entries: readonly RemovedRuleGroup[]) => readonly RemovedRuleGroup[]) =>
        set(removedRuleGroupIdsAtom(removedKey), change),
    [removedKey]
  );
  const toast = useOptionalToast();
  const [importModalOpen, setImportModalOpen] = useState(false);
  const [pendingDeleteGroup, setPendingDeleteGroup] = useState<RuleGroup | null>(null);
  const [pendingDeleteBundleId, setPendingDeleteBundleId] = useState<string | null>(null);
  /** Ends the "rules:*" perf spans of the structural change in flight. */
  const structuralSpanRef = useRef<{ wait?: () => number; save?: () => number }>({});
  const pendingSaveBlueprintRef = pendingRuleGraphSnapshotRef;
  const debouncedSaveTimerRef = useRef<number | undefined>(undefined);
  const structuralDirtyRef = useRef(false);
  // True while a structural persist() is waiting for onCanvasVisible to call onUpdateBlueprint.
  // Reset to false after onUpdateBlueprint fires. A toggle never sets this: it updates Recoil at
  // once (applyToggle), so a toggle's canvas-visible event has nothing left to sync.
  const pendingStructuralForRecoilRef = useRef(false);
  /** Counts structural changes; the save that finishes releases the snapshot only if it is the latest. */
  const structuralChangeSeqRef = useRef(0);
  const flushedChangeSeqRef = useRef(0);
  /**
   * The structural save is done: Recoil gets the structure if it has not taken it over yet, and
   * the snapshot is released so nothing keeps answering for a Recoil that moves on.
   */
  const releaseSavedStructuralSnapshot = useCallback(() => {
    if (flushedChangeSeqRef.current !== structuralChangeSeqRef.current) return;
    const saved = pendingRuleGraphSnapshotRef.current;
    if (saved && pendingStructuralForRecoilRef.current) {
      pendingStructuralForRecoilRef.current = false;
      onUpdateBlueprint((prev) => withRuleGroupsAndBundlesOf(prev, saved));
    }
    pendingRuleGraphSnapshotRef.current = null;
  }, [onUpdateBlueprint]);
  /** Callers waiting for the save that includes their change (see persistStructuralChange). */
  const structuralWaitersRef = useRef(new StructuralSaveWaiters());
  /** The change sequence each save in flight covers. */
  const savedSeqByDefinitionRef = useRef(new WeakMap<object, number>());
  /** The highest change sequence a confirmed save has covered. */
  const confirmedChangeSeqRef = useRef(-1);
  const seqOfSave = (saved: object): number =>
    savedSeqByDefinitionRef.current.get(saved) ?? flushedChangeSeqRef.current;
  const saveBlueprintMutation = useSaveBlueprintMutation({
    // Waiting callers report their own failure; a change nobody waits for gets one toast below.
    silentErrors: true,
    reportSkipped: true,
    // A save a newer change has overtaken holds an older rule graph: it must not reach the cache.
    shouldUpdateCache: (saved) => seqOfSave(saved) >= structuralChangeSeqRef.current,
    onSuccess: (saved) => {
      const savedSeq = seqOfSave(saved);
      confirmedChangeSeqRef.current = Math.max(confirmedChangeSeqRef.current, savedSeq);
      if (savedSeq < structuralChangeSeqRef.current) {
        // Changes were made after this save started (a delete while an import was saving): it
        // confirms only what it carried. The newer change stays dirty and goes out in its own
        // save, so nothing is cleared, released or reported as saved for it here.
        structuralWaitersRef.current.settle(savedSeq);
        return;
      }
      structuralSpanRef.current.save?.();
      structuralSpanRef.current = {};
      setExplicitSaveInProgress(false);
      structuralDirtyRef.current = false;
      drawerStructuralSavePendingRef.current = false;
      structuralSaveEnableMergeRef.current = saved;
      onDrawerStructuralSaveSuccessRef.current?.(saved);
      releaseSavedStructuralSnapshot();
      structuralWaitersRef.current.settle(savedSeq);
    },
    onError: (error, saved) => {
      const savedSeq = seqOfSave(saved);
      // A newer save already confirmed a graph that includes this change, or a newer change is
      // still to be saved: the newer save decides. Its outcome settles the waiters of this one
      // too (a failure of it restores them), so this failure neither restores nor re-saves.
      if (savedSeq <= confirmedChangeSeqRef.current) return;
      if (savedSeq < structuralChangeSeqRef.current) return;
      structuralSpanRef.current = {};
      setExplicitSaveInProgress(false);
      const settled = structuralWaitersRef.current.settle(savedSeq, error);
      if (settled === 0 && !isBlueprintSaveSkippedError(error)) {
        toast?.showToast({
          title: "Couldn't save rule changes",
          message: error.message,
          variant: "error",
          dedupeKey: "rule-structural-save-failed",
        });
      }
    },
  });
  const flushDebouncedSaveRef = useRef<(() => void) | null>(null);
  flushDebouncedSaveRef.current = () => {
    window.clearTimeout(debouncedSaveTimerRef.current);
    debouncedSaveTimerRef.current = undefined;
    if (!structuralDirtyRef.current) return;
    const waiting = pendingSaveBlueprintRef.current;
    if (waiting) {
      structuralSpanRef.current.wait?.();
      structuralSpanRef.current.save = perfSpan("rules:structural-save");
      flushedChangeSeqRef.current = structuralChangeSeqRef.current;
      // The snapshot stays until the save is done (releaseSavedStructuralSnapshot): until then it
      // is the structure Recoil may still lack. Its shapes and shape assignments date from the
      // rule change; the blueprint may have changed since (shapes deleted, a link made), so the
      // save takes both as they are now.
      const recoilNow = readRecoilBlueprint();
      const pending =
        recoilNow?.shapeRuleGroups && pendingRuleGraphMatchesBlueprint(waiting, recoilNow)
          ? { ...waiting, shapeRuleGroups: recoilNow.shapeRuleGroups }
          : waiting;
      const live = getLiveOrnateExport();
      // A structural rule change made in the drawer is the user's edit.
      blueprintService?.markUserEdit?.(pending.externalId);
      // Recoil's assignments may still carry a group the user removed since.
      const pendingWithoutRemoved = withoutRemovedRuleGroups(pending, readRemovedGroupIds());
      const toSave = live
        ? {
            ...pendingWithoutRemoved,
            ornateShapes: sanitizeShapesForSave(
              mergeSuppressedDiagramAnnotationIdsIntoExport(live, pending.ornateShapes)
            ).shapes,
          }
        : pendingWithoutRemoved;
      savedSeqByDefinitionRef.current.set(toSave, structuralChangeSeqRef.current);
      const pageSeq = pageChangeSeqSource.current?.();
      if (pageSeq !== undefined) drawerSaveStartSeq.set(toSave, pageSeq);
      saveBlueprintMutation.mutate(toSave);
    }
  };
  const flushDebouncedSave = useCallback(() => flushDebouncedSaveRef.current?.(), []);
  // Leaving the page (or closing the drawer) must not drop a structural change still waiting for
  // the evaluation: save it now. The save's own callbacks finish after the unmount.
  useEffect(
    () => () => {
      flushDebouncedSaveRef.current?.();
    },
    []
  );
  /** Evaluation went idle: the flipped switch's loader is done, and a pending toggle save can go. */
  const handleEvalComplete = useCallback(() => {
    setEvaluatingToggleId(undefined);
    flushDebouncedSave();
  }, [flushDebouncedSave]);
  const soloHint = `Tip: ${isMacPlatform() ? "⌘" : "Ctrl"}-click a switch to show only that bundle or rule group.`;

  /** Recoil as it is right now: a render's `blueprint` is older than a toggle made since. */
  const readRecoilBlueprint = useRecoilCallback(
    ({ snapshot }) =>
      () =>
        snapshot.getLoadable(activeBlueprintAtom).valueMaybe(),
    []
  );

  /**
   * Returns the freshest blueprint for the handlers: the structural change still waiting for
   * Recoil (activeBlueprintAtom gets it ~1.5s after RULE_TOGGLE_CANVAS_VISIBLE_EVENT), else Recoil.
   * A toggle updates both, so either one carries every flag.
   */
  const getLatestBlueprint = useCallback(
    () =>
      withoutRemovedRuleGroups(
        pendingSaveBlueprintRef.current ?? readRecoilBlueprint() ?? blueprint,
        readRemovedGroupIds()
      ),
    [blueprint, readRecoilBlueprint, readRemovedGroupIds]
  );

  const openRuleGroupModal = useCallback(
    (groupId: string) => {
      const bp = getLatestBlueprint();
      const group = (bp?.ruleGroups ?? ruleGroups).find((g) => g.id === groupId);
      if (!group) return;
      setRuleGroupModal({ draftGroup: group, isNew: false });
    },
    [getLatestBlueprint, ruleGroups]
  );

  const openCreateRuleGroupModal = useCallback(
    (opts?: { expandAi?: boolean; assignBundleId?: string }) => {
      const bp = getLatestBlueprint();
      const count = bp?.ruleGroups?.length ?? ruleGroups.length;
      const id = uuid();
      setRuleGroupModal({
        draftGroup: {
          id,
          name: defaultNewRuleGroupName(count),
          rules: [],
          enabled: true,
        },
        isNew: true,
        expandAi: opts?.expandAi,
        assignBundleId: opts?.assignBundleId,
      });
    },
    [getLatestBlueprint, ruleGroups.length]
  );

  const closeRuleGroupModal = useCallback(() => {
    setRuleGroupModal(null);
  }, []);

  const stampBlueprintExternalId = useCallback(
    (next: BlueprintDefinition): BlueprintDefinition => ({
      ...next,
      externalId: next.externalId ?? blueprint?.externalId,
    }),
    [blueprint?.externalId]
  );

  // Save is triggered by EvaluatingRulesBanner via onEvalComplete below (eval-idle transition).
  // Moved there so ruleEvaluationFetchingAtom changes don't re-render the full drawer.

  // pendingSaveBlueprintRef is retired when its structural save is done
  // (releaseSavedStructuralSnapshot), never by looking at what Recoil shows: a background DMS
  // refetch can overwrite activeBlueprintAtom with stale server data before the save completes.
  // Every new persist() call replaces it, so it stays current until then.

  // Apply the pending blueprint atom update after canvas has painted its first frame.
  // This defers the ~4s React cascade until AFTER colors are visible, not before.
  useEffect(() => {
    const onCanvasVisible = () => {
      const pending = pendingSaveBlueprintRef.current;
      if (!pending) return;
      // A toggle has already updated Recoil (applyToggle); only a structural change still waits
      // for it here, so the full tree reflects the new rule/shape state.
      if (!pendingStructuralForRecoilRef.current) return;
      pendingStructuralForRecoilRef.current = false;
      startTransition(() => {
        onUpdateBlueprint((prev) => withRuleGroupsAndBundlesOf(prev, pending));
      });
    };
    document.addEventListener(RULE_TOGGLE_CANVAS_VISIBLE_EVENT, onCanvasVisible);
    return () => document.removeEventListener(RULE_TOGGLE_CANVAS_VISIBLE_EVENT, onCanvasVisible);
  }, [onUpdateBlueprint]);

  const persist = useCallback(
    (next: BlueprintDefinition) => {
      const reconciled = reconcileToggleHierarchy(next.ruleGroups || [], next.ruleBundles || []);
      const withReconciled: BlueprintDefinition = {
        ...next,
        ruleGroups: reconciled.ruleGroups,
        ruleBundles: reconciled.ruleBundles,
      };
      const stamped = stampBlueprintExternalId(withReconciled);
      // A group the user just created is on, an imported one is off: remember it like a toggle.
      storeRuleToggles(
        ruleToggleScope(client, user, stamped.externalId ?? blueprint?.externalId),
        stamped
      );
      structuralSpanRef.current.wait ??= perfSpan("rules:wait-for-evaluation");
      structuralDirtyRef.current = true;
      drawerStructuralSavePendingRef.current = true;
      pendingToggleOnlyRef.current = false;
      skipSidebarPublishCountRef.current = 3;
      pendingStructuralForRecoilRef.current = true;
      structuralChangeSeqRef.current += 1;
      pendingSaveBlueprintRef.current = stamped;
      setRuleEvaluationRequested(true);
      // Do not dispatch trigger-evaluation here — it stamps lastRuleToggleAtRef and suppresses
      // the fetchChanged eval pass that must load bindings for newly created rules/groups.
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(stamped.ruleGroups, stamped.ruleBundles),
            blueprint: stamped,
            source: "persist",
          },
        })
      );
      // The save is triggered by the isEvaluatingRules effect above (eval-idle transition).
      // 10s fallback in case the eval never settles (e.g. persistent error).
      window.clearTimeout(debouncedSaveTimerRef.current);
      debouncedSaveTimerRef.current = window.setTimeout(flushDebouncedSave, 10000);
    },
    [
      blueprint?.externalId,
      client,
      flushDebouncedSave,
      setRuleEvaluationRequested,
      stampBlueprintExternalId,
      user,
    ]
  );

  /**
   * A toggle changes view state only. Recoil (the one source of on/off) is updated at once, so the
   * switches, the Inspector, evaluation and the canvas all see it in the same render, and the
   * choice is stored for this user (see rule-toggle-storage.ts). Nothing is saved for the flags
   * themselves. A toggle that also gives the group to shapes changes `shapeRuleGroups`; that is an
   * ordinary edit and goes out with the page's autosave (editors only).
   */
  const applyToggle = useCallback(
    (base: BlueprintDefinition, next: BlueprintDefinition) => {
      const reconciled = reconcileToggleHierarchy(next.ruleGroups || [], next.ruleBundles || []);
      const stamped = stampBlueprintExternalId({
        ...next,
        ruleGroups: reconciled.ruleGroups,
        ruleBundles: reconciled.ruleBundles,
      });
      const assigned = addedRuleGroupAssignments(base.shapeRuleGroups, stamped.shapeRuleGroups);
      pendingToggleOnlyRef.current = true;
      onUpdateBlueprint((prev) => withToggledRuleGraph(prev, stamped, assigned));
      mirrorToggledGraphOntoPending(stamped, assigned);
      storeRuleToggles(
        ruleToggleScope(client, user, stamped.externalId ?? blueprint?.externalId),
        stamped
      );
      setRuleEvaluationRequested(true);
      document.dispatchEvent(new Event("trigger-evaluation"));
      document.dispatchEvent(
        new CustomEvent(SCHEDULE_RULE_STATE_EVAL_EVENT, {
          detail: {
            sig: computeRuleEnabledSig(stamped.ruleGroups, stamped.ruleBundles),
            blueprint: stamped,
            source: "persist-toggle",
          },
        })
      );
    },
    [
      blueprint?.externalId,
      client,
      onUpdateBlueprint,
      setRuleEvaluationRequested,
      stampBlueprintExternalId,
      user,
    ]
  );

  /** Structural persist + deferred rule-graph-only Recoil sync (never replaces ornateShapes in Recoil). */
  const persistStructuralChange = useCallback(
    (saveSnapshot: BlueprintDefinition): Promise<void> => {
      setExplicitSaveInProgress(true);
      pendingStructuralForRecoilRef.current = false;
      const recoilBase = pendingSaveBlueprintRef.current ?? blueprint ?? saveSnapshot;
      persist({
        ...recoilBase,
        ruleGroups: saveSnapshot.ruleGroups,
        ruleBundles: saveSnapshot.ruleBundles,
        shapeRuleGroups: saveSnapshot.shapeRuleGroups,
        // Live canvas export for DMS save only — not written into activeBlueprintAtom.
        ...(saveSnapshot.ornateShapes !== undefined
          ? { ornateShapes: saveSnapshot.ornateShapes }
          : {}),
      });
      const ruleGraphPatch = {
        ruleGroups: saveSnapshot.ruleGroups,
        ruleBundles: saveSnapshot.ruleBundles,
        shapeRuleGroups: saveSnapshot.shapeRuleGroups,
      };
      const base = pendingSaveBlueprintRef.current ?? blueprint ?? recoilBase;
      if (base) {
        // Sync Recoil immediately so BlueprintPage autosave cannot overwrite DMS with a
        // stale rule graph while eval is still running (deferred setTimeout caused reload loss).
        onUpdateBlueprint((prev) => withCanvasOf(prev, { ...base, ...ruleGraphPatch }));
      }
      // Settles when the save that includes this change is confirmed, rejects when it fails or
      // is refused. The wait for evaluation to go idle (or the 10 s fallback) is unchanged.
      return structuralWaitersRef.current.wait(structuralChangeSeqRef.current);
    },
    [persist, onUpdateBlueprint, blueprint, setExplicitSaveInProgress]
  );

  const inBundleSet = useMemo(() => groupIdsInBundles(ruleBundles), [ruleBundles]);
  const ungroupedGroups = useMemo(
    () => ruleGroups.filter((g) => !inBundleSet.has(g.id)),
    [ruleGroups, inBundleSet]
  );

  const handleNewRuleGroup = () => {
    if (!blueprint) return;
    openCreateRuleGroupModal();
  };

  const handleNewBundle = () => {
    if (!blueprint) return;
    setExplicitSaveInProgress(true);
    const id = uuid();
    const name = `Bundle ${(ruleBundles.length || 0) + 1}`;
    persist({
      ...blueprint,
      ruleBundles: [
        ...ruleBundles,
        {
          id,
          name,
          ruleGroupIds: [],
          enabled: true,
          bulkApply: true,
        },
      ],
    });
    setOpenBundles((o) => ({ ...o, [id]: true }));
    toast?.showToast({ title: `Created "${name}"`, variant: "success" });
  };

  /** The error toast of a structural change that was not saved, with a Retry for the user. */
  const reportStructuralFailure = useCallback(
    (title: string, error: Error, retry: () => void) => {
      toast?.showToast({
        title,
        message: isBlueprintSaveSkippedError(error)
          ? "The blueprint was still getting ready. Try again in a moment."
          : error.message,
        variant: "error",
        dedupeKey: `structural-failure|${title}`,
        action: { label: "Retry", onClick: retry },
      });
    },
    [toast]
  );

  /**
   * Saves the graph that puts removed groups back after a failed remove. The group is already back
   * in the local state, so a failure here only needs telling: the next autosave tries again.
   */
  const persistRestore = (label: string, dedupeId: string, graph: BlueprintDefinition) => {
    persistStructuralChange(graph).catch((error: Error) => {
      toast?.showToast({
        title: `Couldn't put back "${label}"`,
        message: isBlueprintSaveSkippedError(error)
          ? "The blueprint was still getting ready. It will be saved again in a moment."
          : error.message,
        variant: "error",
        dedupeKey: `restore-failure|${dedupeId}`,
      });
    });
  };

  const removeFromBlueprint = (params: {
    bp: BlueprintDefinition;
    removedIds: string[];
    nextRuleGroups: RuleGroup[] | undefined;
    nextBundles: RuleBundle[];
    nextShapeRuleGroups: Record<string, string[]>;
    label: string;
    dedupeId: string;
    restoreSpec: Parameters<typeof restoreRemovedRuleGraph>[2];
    onRetry: () => void;
  }) => {
    const {
      bp,
      removedIds,
      nextRuleGroups,
      nextBundles,
      nextShapeRuleGroups,
      label,
      dedupeId,
      restoreSpec,
      onRetry,
    } = params;
    // Remembered until DMS agrees: a save already running, or a refetch that started before this
    // delete, still carries the group and must not bring it back.
    updateRemovedGroups((entries) => recordRemovedRuleGroups(entries, removedIds));
    blueprintService?.markRuleGroupsRemoved?.(bp.externalId, removedIds);
    const confirmed = persistStructuralChange({
      ...bp,
      ruleGroups: nextRuleGroups,
      ruleBundles: nextBundles,
      shapeRuleGroups: nextShapeRuleGroups,
    });
    // The toast waits for the confirmed save; a failed one brings the group back.
    confirmed.then(
      () => {
        updateRemovedGroups((entries) => markRemovedRuleGroupsSaved(entries, removedIds));
        toast?.showToast({
          title: `Removed "${label}" from this blueprint`,
          variant: "delete",
        });
      },
      (error: Error) => {
        updateRemovedGroups((entries) => forgetRemovedRuleGroups(entries, removedIds));
        const latest = getLatestBlueprint();
        blueprintService?.markRuleGroupsRestored?.(bp.externalId, removedIds);
        if (latest) {
          persistRestore(label, dedupeId, restoreRemovedRuleGraph(bp, latest, restoreSpec));
        }
        reportStructuralFailure(`Couldn't remove "${label}"`, error, onRetry);
      }
    );
  };

  const onDeleteRuleGroup = (ruleGroup: RuleGroup) => {
    const bp = getLatestBlueprint();
    if (!bp) return;
    removeFromBlueprint({
      bp,
      removedIds: [ruleGroup.id],
      nextRuleGroups: bp.ruleGroups?.filter((r) => r.id !== ruleGroup.id),
      nextBundles: (bp.ruleBundles || []).map((b) => ({
        ...b,
        ruleGroupIds: (b.ruleGroupIds || []).filter((id) => id !== ruleGroup.id),
      })),
      nextShapeRuleGroups: pruneRuleGroupIdFromShapeRuleGroups(
        bp.shapeRuleGroups ?? {},
        ruleGroup.id
      ),
      label: ruleGroup.name,
      dedupeId: ruleGroup.id,
      restoreSpec: { groupIds: [ruleGroup.id] },
      onRetry: () => onDeleteRuleGroupRef.current(ruleGroup),
    });
  };
  const onDeleteRuleGroupRef = useRef(onDeleteRuleGroup);
  onDeleteRuleGroupRef.current = onDeleteRuleGroup;

  const onUpdateBundles = (next: RuleBundle[]) => {
    if (!blueprint) return;
    persist({
      ...blueprint,
      ruleBundles: next,
    });
  };

  const handleBundleUpdate = (bundle: RuleBundle) => {
    if (!blueprint) return;
    onUpdateBundles(ruleBundles.map((b) => (b.id === bundle.id ? bundle : b)));
  };

  const handleDeleteBundle = (bundleId: string) => {
    const bp = getLatestBlueprint();
    if (!bp) return;
    const latestBundles = bp.ruleBundles ?? [];
    const latestGroups = bp.ruleGroups ?? [];
    const bundle = latestBundles.find((b) => b.id === bundleId);
    if (!bundle) return;

    const memberIds = bundle.ruleGroupIds || [];
    const groupIdsInOtherBundles = new Set<string>();
    for (const b of latestBundles) {
      if (b.id === bundleId) continue;
      for (const gid of b.ruleGroupIds || []) {
        groupIdsInOtherBundles.add(gid);
      }
    }

    // Remove this bundle's members from the blueprint (including global / library-linked
    // groups). Otherwise they stay in `ruleGroups` but belong to no bundle → "Ungrouped".
    // Groups still referenced by another bundle stay linked.
    const idsToRemoveFromBlueprint = new Set<string>();
    for (const gid of memberIds) {
      if (groupIdsInOtherBundles.has(gid)) continue;
      idsToRemoveFromBlueprint.add(gid);
    }

    let nextShapeRuleGroups = bp.shapeRuleGroups ?? {};
    for (const gid of idsToRemoveFromBlueprint) {
      nextShapeRuleGroups = pruneRuleGroupIdFromShapeRuleGroups(nextShapeRuleGroups, gid);
    }

    removeFromBlueprint({
      bp,
      removedIds: [...idsToRemoveFromBlueprint],
      nextRuleGroups: latestGroups.filter((r) => !idsToRemoveFromBlueprint.has(r.id)),
      nextBundles: latestBundles.filter((b) => b.id !== bundleId),
      nextShapeRuleGroups,
      label: bundle.name,
      dedupeId: bundleId,
      restoreSpec: { groupIds: idsToRemoveFromBlueprint, bundleIds: [bundleId] },
      onRetry: () => handleDeleteBundleRef.current(bundleId),
    });
  };
  const handleDeleteBundleRef = useRef(handleDeleteBundle);
  handleDeleteBundleRef.current = handleDeleteBundle;

  // Switching a group on brings all of its rules on; individual rules were left off
  // while it was off, and a group with every rule off counts as off.
  const turnOn = (g: RuleGroup): RuleGroup => ({
    ...g,
    enabled: true,
    rules: (g.rules || []).map((r) => ({ ...r, enabled: true })),
  });

  const applyReconciled = (
    bp: BlueprintDefinition,
    nextGroups: RuleGroup[],
    nextBundles: RuleBundle[]
  ) => {
    const reconciled = reconcileToggleHierarchy(nextGroups, nextBundles);
    applyToggle(bp, {
      ...bp,
      ruleGroups: reconciled.ruleGroups,
      ruleBundles: reconciled.ruleBundles,
    });
  };

  const handleToggleBundleSwitch = (bundle: RuleBundle, on: boolean) => {
    if (explicitSaveInProgress) return;
    const bp = getLatestBlueprint();
    if (!bp) return;
    setEvaluatingToggleId(bundle.id);
    const toggled = { ...bundle, enabled: on };
    const latestGroups = bp.ruleGroups || [];
    const latestBundles = bp.ruleBundles || [];
    const gset = new Set(bundle.ruleGroupIds || []);

    const nextGroups =
      gset.size > 0
        ? latestGroups.map((g) => (!gset.has(g.id) ? g : on ? turnOn(g) : { ...g, enabled: false }))
        : latestGroups;

    const nextBundles = latestBundles.map((b) => (b.id === bundle.id ? toggled : b));
    applyReconciled(bp, nextGroups, nextBundles);
  };

  const handleToggleBundle = (bundle: RuleBundle, e: React.MouseEvent) => {
    const bp = getLatestBlueprint();
    if (!bp) return;
    const latestBundles = bp.ruleBundles || [];
    const latestGroups = bp.ruleGroups || [];
    if (e.metaKey || e.ctrlKey) {
      setEvaluatingToggleId(bundle.id);
      const targetGroupIds = new Set(bundle.ruleGroupIds || []);
      const otherBundledGroupIds = new Set<string>();
      for (const b of latestBundles) {
        if (b.id === bundle.id) continue;
        for (const gid of b.ruleGroupIds || []) {
          if (!targetGroupIds.has(gid)) {
            otherBundledGroupIds.add(gid);
          }
        }
      }

      const nextGroups = latestGroups.map((g) => {
        if (targetGroupIds.has(g.id)) return turnOn(g);
        if (otherBundledGroupIds.has(g.id)) return { ...g, enabled: false };
        return g;
      });

      const nextBundles = latestBundles.map((b) => ({
        ...b,
        enabled: b.id === bundle.id,
      }));

      applyReconciled(bp, nextGroups, nextBundles);
      return;
    }
    handleToggleBundleSwitch(bundle, bundle.enabled === false);
  };

  const handleToggleGroupSwitch = (
    group: RuleGroup,
    _containingBundle: RuleBundle | undefined,
    on: boolean
  ) => {
    if (explicitSaveInProgress) return;
    const bp = getLatestBlueprint();
    if (!bp) return;
    setEvaluatingToggleId(group.id);
    const latestGroups = bp.ruleGroups || [];
    const latestBundles = bp.ruleBundles || [];
    const nextGroups = latestGroups.map((g) =>
      g.id !== group.id ? g : on ? turnOn(g) : { ...g, enabled: false }
    );

    applyReconciled(bp, nextGroups, latestBundles);
  };

  const handleToggleRuleSwitch = (
    group: RuleGroup,
    ruleId: string,
    on: boolean,
    containingBundle?: RuleBundle
  ) => {
    if (explicitSaveInProgress) return;
    const bp = getLatestBlueprint();
    if (!bp) return;
    setEvaluatingToggleId(ruleId);
    const latestGroup = (bp.ruleGroups || []).find((g) => g.id === group.id);
    const latestBundle = containingBundle
      ? (bp.ruleBundles || []).find((b) => b.id === containingBundle.id)
      : undefined;
    const result = applyIndividualRuleToggle({
      ruleGroups: bp.ruleGroups || [],
      ruleBundles: bp.ruleBundles || [],
      groupId: group.id,
      ruleId,
      on,
      groupEnabled: latestGroup?.enabled ?? group.enabled,
      containingBundle: containingBundle
        ? {
            id: containingBundle.id,
            enabled: latestBundle?.enabled ?? containingBundle.enabled,
          }
        : undefined,
    });
    applyReconciled(bp, result.ruleGroups as RuleGroup[], result.ruleBundles as RuleBundle[]);
  };

  const handleToggleGroup = (group: RuleGroup, e: React.MouseEvent, clickedBundle?: RuleBundle) => {
    const bp = getLatestBlueprint();
    if (!bp) return;
    const latestGroups = bp.ruleGroups || [];
    const latestBundles = bp.ruleBundles || [];
    if (e.metaKey || e.ctrlKey) {
      setEvaluatingToggleId(group.id);
      const targetBundle =
        clickedBundle ?? latestBundles.find((b) => (b.ruleGroupIds ?? []).includes(group.id));

      let nextGroups: RuleGroup[];

      if (targetBundle) {
        // Solo within targetBundle only
        const sameBundleGroupIds = new Set(targetBundle.ruleGroupIds ?? []);
        nextGroups = latestGroups.map((g) => {
          if (g.id === group.id) return turnOn(g);
          if (sameBundleGroupIds.has(g.id)) return { ...g, enabled: false };
          // Other bundles and their groups are untouched
          return g;
        });
      } else {
        // Group not in any bundle: solo among ungrouped groups only; bundled groups untouched
        const inBundleSet = groupIdsInBundles(latestBundles);
        nextGroups = latestGroups.map((g) => {
          if (g.id === group.id) return turnOn(g);
          if (!inBundleSet.has(g.id)) return { ...g, enabled: false };
          // Bundled groups untouched
          return g;
        });
      }

      applyReconciled(bp, nextGroups, latestBundles);
    } else {
      handleToggleGroupSwitch(group, clickedBundle, group.enabled === false);
    }
  };

  // Stable ref so memoized BundleRow/UngroupedGroupRow never get stale closures
  // and memo comparisons don't break on every render due to new handler references.
  const actionsRef = useRef<DrawerActions>({} as DrawerActions);
  actionsRef.current = {
    handleToggleBundle,
    handleToggleBundleSwitch,
    handleToggleGroupSwitch,
    handleToggleGroup,
    handleToggleRuleSwitch,
    onDeleteRuleGroup,
    handleDeleteBundle,
    requestDeleteRuleGroup: setPendingDeleteGroup,
    requestDeleteBundle: setPendingDeleteBundleId,
    setOpenBundles,
    setOpenGroups,
    openRuleGroupModal,
    setSelectedBundleId,
  };

  const deleteConfirmDialogsElement = (
    <>
      <ConfirmDeleteDialog
        open={pendingDeleteGroup !== null}
        title="Delete rule group?"
        description="This cannot be undone."
        onConfirm={() => {
          if (pendingDeleteGroup) {
            onDeleteRuleGroup(pendingDeleteGroup);
          }
          setPendingDeleteGroup(null);
        }}
        onCancel={() => setPendingDeleteGroup(null)}
      />
      <ConfirmDeleteDialog
        open={pendingDeleteBundleId !== null}
        title="Delete bundle?"
        description="This cannot be undone."
        onConfirm={() => {
          if (pendingDeleteBundleId) {
            handleDeleteBundle(pendingDeleteBundleId);
          }
          setPendingDeleteBundleId(null);
        }}
        onCancel={() => setPendingDeleteBundleId(null)}
      />
    </>
  );

  const handleAssignGroupToBundle = (bundleId: string, groupId: string) => {
    if (!blueprint) return;
    onUpdateBundles(
      ruleBundles.map((b) =>
        b.id === bundleId
          ? {
              ...b,
              ruleGroupIds: [...new Set([...(b.ruleGroupIds || []), groupId])],
            }
          : b
      )
    );
  };

  const handleRemoveGroupFromBundle = (bundleId: string, groupId: string) => {
    if (!blueprint) return;
    onUpdateBundles(
      ruleBundles.map((b) =>
        b.id === bundleId
          ? {
              ...b,
              ruleGroupIds: (b.ruleGroupIds || []).filter((id) => id !== groupId),
            }
          : b
      )
    );
  };

  const handleCreateNewRuleGroupInBundle = (bundleId: string) => {
    if (!blueprint) return;
    setSelectedBundleId(undefined);
    openCreateRuleGroupModal({ assignBundleId: bundleId });
  };

  /**
   * Saves a group from the rule group modal. Its scope arrives as its tags (set in "Applies to");
   * `scopeChange` adds what tags can't say: the unlinked shapes that hold it explicitly, and the
   * explicit assignments "All" has always written for older app versions. Linked shapes then get
   * their groups from scope, by the rule evaluation uses (`deriveShapeRuleGroups`).
   */
  const handleModalApply = useCallback(
    (
      ruleGroup: RuleGroup,
      scopeChange: RuleGroupScopeChange | undefined,
      meta: RuleGroupModalApplyMeta
    ) => {
      const bp = getLatestBlueprint();
      if (!bp) return;

      const latestGroups = bp.ruleGroups ?? [];
      let nextRuleGroups: RuleGroup[];
      let nextRuleBundles = [...(bp.ruleBundles || [])];

      if (meta.isNew) {
        const mergedGroup: RuleGroup = {
          ...ruleGroup,
          enabled: true,
          rules: (ruleGroup.rules ?? []).map((r) => ({ ...r, enabled: r.enabled ?? true })),
        };
        nextRuleGroups = [...latestGroups, mergedGroup];
        const bundleName = meta.aiMeta?.bundleName;
        nextRuleBundles = nextRuleBundles.map((b) => {
          const matches = meta.bundleId
            ? b.id === meta.bundleId
            : Boolean(bundleName) &&
              (b.name === bundleName || b.name.trim().toLowerCase() === bundleName?.toLowerCase());
          if (!matches) return b;
          return { ...b, ruleGroupIds: [...new Set([...(b.ruleGroupIds || []), mergedGroup.id])] };
        });
      } else {
        const latest = latestGroups.find((g) => g.id === ruleGroup.id);
        // On/off flags are Recoil's (a toggle may have happened while the modal was open).
        const mergedRuleGroup: RuleGroup = {
          ...ruleGroup,
          enabled: latest?.enabled ?? ruleGroup.enabled,
          rules: (ruleGroup.rules ?? []).map((r) => {
            const latestRule = latest?.rules?.find((lr) => lr.id === r.id);
            return { ...r, enabled: latestRule?.enabled ?? r.enabled };
          }),
        };
        nextRuleGroups = latestGroups.map((r) => (r.id === ruleGroup.id ? mergedRuleGroup : r));
      }

      // Use live canvas export (mirrors handleImportGroup) — Recoil ornateShapes may lag the
      // canvas during the window between overlay-clear and the initial autosave round-trip, so
      // saving bp.ornateShapes would overwrite DMS with a canvas missing annotation rects.
      const liveShapes = getLiveOrnateExport() ?? bp.ornateShapes;
      const shapeRuleGroups = shapeRuleGroupsAfterScopeChange(
        {
          ...bp,
          ornateShapes: liveShapes,
          ruleGroups: nextRuleGroups,
          ruleBundles: nextRuleBundles,
          shapeRuleGroups: readRecoilBlueprint()?.shapeRuleGroups ?? bp.shapeRuleGroups,
        },
        ruleGroup.id,
        scopeChange,
        ruleViewKindsRef.current
      );
      const confirmed = persistStructuralChange({
        ...bp,
        ruleGroups: nextRuleGroups,
        ruleBundles: nextRuleBundles,
        shapeRuleGroups,
        ornateShapes: liveShapes,
      });
      // Rules this apply removed: the user hears of it only once DMS really dropped them.
      const before = (bp.ruleGroups ?? []).find((g) => g.id === ruleGroup.id);
      const removedRules = meta.isNew
        ? []
        : (before?.rules ?? []).filter((r) => !(ruleGroup.rules ?? []).some((n) => n.id === r.id));
      if (before && removedRules.length > 0) {
        const removedIds = new Set(removedRules.map((r) => r.id));
        const what =
          removedRules.length === 1
            ? `"${removedRules[0].name?.trim() || "rule"}"`
            : `${removedRules.length} rules`;
        const putBack = (error: Error) => {
          const latest = getLatestBlueprint();
          if (latest) void persistStructuralChange(restoreRemovedRules(before, latest, removedIds));
          reportStructuralFailure(`Couldn't remove ${what}`, error, () =>
            handleModalApplyRef.current(ruleGroup, scopeChange, meta)
          );
        };
        confirmed.then(() => {
          const stuck = new Set(blueprintService?.getUnconfirmedRuleDeletes?.(bp.externalId) ?? []);
          if (removedRules.some((r) => stuck.has(r.id))) {
            putBack(new Error("The rule is still stored and was not deleted."));
            return;
          }
          toast?.showToast({
            title: `Removed ${what} from "${ruleGroup.name}"`,
            variant: "delete",
            dedupeKey: `rule-removed|${ruleGroup.id}|${[...removedIds].join(",")}`,
          });
        }, putBack);
      }
      triggerGroupHighlight(ruleGroup.id);
      if (meta.isNew) {
        toast?.showToast({ title: `Created "${ruleGroup.name}"`, variant: "success" });
      }
    },
    [
      getLatestBlueprint,
      persistStructuralChange,
      readRecoilBlueprint,
      triggerGroupHighlight,
      getLiveOrnateExport,
      blueprintService,
      reportStructuralFailure,
      toast,
    ]
  );
  const handleModalApplyRef = useRef(handleModalApply);
  handleModalApplyRef.current = handleModalApply;

  /**
   * A scope change asked for outside the drawer (the Inspector's RULES section): the group's tags
   * and explicit assignments of unlinked shapes, saved by the same structural save as any rule
   * change made here.
   */
  const applyScopeEditRef = useRef<
    (
      edit: Parameters<typeof withExplicitAssignmentEdit>[1] & {
        tags?: "all" | string[];
      }
    ) => boolean
  >(() => false);
  applyScopeEditRef.current = (edit) => {
    if (!hasEditAccess) return false;
    const bp = getLatestBlueprint();
    if (!bp || !(bp.ruleGroups ?? []).some((g) => g.id === edit.groupId)) return false;
    const tags = edit.tags;
    const ruleGroups =
      tags === undefined
        ? bp.ruleGroups
        : (bp.ruleGroups ?? []).map((g) =>
            g.id === edit.groupId ? setRuleGroupScope(g, tags) : g
          );
    const stored = readRecoilBlueprint()?.shapeRuleGroups ?? bp.shapeRuleGroups ?? {};
    const explicit = withExplicitAssignmentEdit(stored, edit);
    const liveShapes = getLiveOrnateExport() ?? bp.ornateShapes;
    const kinds = ruleViewKindsRef.current;
    // Without the views' kinds, linked shapes are left to the page's scope upkeep: it waits for
    // them rather than guess.
    const shapeRuleGroups = kinds
      ? deriveShapeRuleGroups(
          { ...bp, ornateShapes: liveShapes, ruleGroups, shapeRuleGroups: explicit },
          kinds
        )
      : explicit;
    persistStructuralChange({ ...bp, ornateShapes: liveShapes, ruleGroups, shapeRuleGroups });
    return true;
  };
  useEffect(() => registerRuleScopeEditor((edit) => applyScopeEditRef.current(edit)), []);

  /** An import that was not saved: the added groups and bundle come out again. */
  const withdrawImport = useCallback(
    (groupIds: string[], bundleId: string | undefined) => {
      const latest = getLatestBlueprint();
      if (!latest) return;
      void persistStructuralChange(withdrawImportedRuleGraph(latest, { groupIds, bundleId }));
    },
    [getLatestBlueprint, persistStructuralChange]
  );

  const handleImportGroup = useCallback(
    async (stub: { id: string; tags?: string[] }) => {
      const bp = getLatestBlueprint();
      if (!bp || !blueprintService) return;
      setRuleLibraryImportLock((n) => n + 1);
      try {
        const returnedGroups = await blueprintService.importRuleGroupToBlueprint(
          bp.externalId,
          stub.id,
          nextDisplayOrder(bp.ruleGroups),
          bp.ruleGroups ?? []
        );
        // Merge into the blueprint as it is now: edits made while the import ran stay.
        const latest = getLatestBlueprint() ?? bp;
        if (latest.externalId !== bp.externalId) return;
        // Added back by the user: no longer a removed group.
        updateRemovedGroups((entries) => forgetRemovedRuleGroups(entries, [stub.id]));
        blueprintService.markRuleGroupsRestored?.(bp.externalId, [stub.id]);
        // Imported groups keep their library scope (tags), written the one way scope is written.
        const ruleGroups = mergeImportedRuleGroups(
          latest.ruleGroups ?? [],
          withImportedScope(returnedGroups),
          [stub.id]
        );
        // Use live canvas shapes — Recoil ornateShapes often lags newly-added TS shapes.
        // Also persist liveShapes so we don't overwrite DMS with the stale empty Recoil state.
        const liveShapes = ornateViewer?.current?.export() ?? latest.ornateShapes;
        // The imported group reaches the shapes its scope covers, by the rule evaluation uses.
        const shapeRuleGroups = deriveShapeRuleGroups(
          { ...latest, ornateShapes: liveShapes, ruleGroups },
          ruleViewKindsRef.current
        );
        const addedGroupIds = ruleGroups
          .map((g) => g.id)
          .filter((id) => !(latest.ruleGroups ?? []).some((g) => g.id === id));
        const confirmed = persistStructuralChange({
          ...latest,
          ornateShapes: liveShapes,
          ruleGroups,
          shapeRuleGroups,
        });
        const label = returnedGroups.find((g) => g.id === stub.id)?.name ?? "rule group";
        // Resolves once the import is saved. A failed save takes the group out again.
        return confirmed.catch((error: Error) => {
          withdrawImport(addedGroupIds, undefined);
          reportStructuralFailure(`Couldn't add "${label}"`, error, () => {
            void handleImportGroupRef.current(stub).catch(() => undefined);
          });
          throw error;
        });
      } finally {
        setRuleLibraryImportLock((n) => Math.max(0, n - 1));
      }
    },
    [
      getLatestBlueprint,
      blueprintService,
      ornateViewer,
      persistStructuralChange,
      setRuleLibraryImportLock,
      updateRemovedGroups,
      withdrawImport,
      reportStructuralFailure,
    ]
  );
  const handleImportGroupRef = useRef(handleImportGroup);
  handleImportGroupRef.current = handleImportGroup;

  const handleImportBundle = useCallback(
    async (bundleId: string, knownMemberGroupIds?: string[]) => {
      const bp = getLatestBlueprint();
      if (!bp || !blueprintService) return;
      setRuleLibraryImportLock((n) => n + 1);
      try {
        const linkedGroupIds = (bp.ruleGroups ?? []).map((g) => g.id);
        const endImport = perfSpan("rules:import-bundle");
        const { ruleGroups: returnedGroups, ruleBundles: returnedBundles } =
          await blueprintService.importRuleBundleToBlueprint(
            bp.externalId,
            bundleId,
            linkedGroupIds,
            nextDisplayOrder(bp.ruleBundles),
            knownMemberGroupIds,
            bp.ruleGroups ?? []
          );
        endImport();
        // Only the imported bundle and its new groups are taken from the result; the bundle list
        // the import read back from the server lacks bundles not saved yet.
        const latest = getLatestBlueprint() ?? bp;
        if (latest.externalId !== bp.externalId) return;
        const bundle = returnedBundles.find((b) => b.id === bundleId);
        const groupIdsFromBundle = bundle?.ruleGroupIds ?? knownMemberGroupIds ?? [];
        updateRemovedGroups((entries) => forgetRemovedRuleGroups(entries, groupIdsFromBundle));
        blueprintService.markRuleGroupsRestored?.(bp.externalId, groupIdsFromBundle);
        const ruleGroups = mergeImportedRuleGroups(
          latest.ruleGroups ?? [],
          withImportedScope(returnedGroups),
          groupIdsFromBundle
        );
        const ruleBundles = mergeImportedRuleBundle(latest.ruleBundles ?? [], bundle);
        // Use live canvas shapes — Recoil ornateShapes often lags newly-added TS shapes.
        // Also persist liveShapes so we don't overwrite DMS with the stale empty Recoil state.
        const liveShapes = ornateViewer?.current?.export() ?? latest.ornateShapes;
        const shapeRuleGroups = deriveShapeRuleGroups(
          { ...latest, ornateShapes: liveShapes, ruleGroups, ruleBundles },
          ruleViewKindsRef.current
        );

        const addedGroupIds = ruleGroups
          .map((g) => g.id)
          .filter((id) => !(latest.ruleGroups ?? []).some((g) => g.id === id));
        const addedBundleId = (latest.ruleBundles ?? []).some((b) => b.id === bundleId)
          ? undefined
          : bundleId;
        const confirmed = persistStructuralChange({
          ...latest,
          ornateShapes: liveShapes,
          ruleGroups,
          ruleBundles,
          shapeRuleGroups,
        });
        const label = bundle?.name ?? "bundle";
        return confirmed.catch((error: Error) => {
          withdrawImport(addedGroupIds, addedBundleId);
          reportStructuralFailure(`Couldn't add "${label}"`, error, () => {
            void handleImportBundleRef
              .current(bundleId, knownMemberGroupIds)
              .catch(() => undefined);
          });
          throw error;
        });
      } finally {
        setRuleLibraryImportLock((n) => Math.max(0, n - 1));
      }
    },
    [
      getLatestBlueprint,
      blueprintService,
      ornateViewer,
      persistStructuralChange,
      setRuleLibraryImportLock,
      updateRemovedGroups,
      withdrawImport,
      reportStructuralFailure,
    ]
  );
  const handleImportBundleRef = useRef(handleImportBundle);
  handleImportBundleRef.current = handleImportBundle;

  const ruleGroupModalElement =
    ruleGroupModal && blueprint ? (
      <RuleGroupModal
        visible
        onClose={closeRuleGroupModal}
        draftGroup={ruleGroupModal.draftGroup}
        isNew={ruleGroupModal.isNew}
        onApply={handleModalApply}
        selectedShape={selectedShape}
        hasEditAccess={hasEditAccess}
        sdk={client ?? null}
        agentId={blueprintAgentId}
        buildContextPreamble={buildContextPreamble}
        getLiveOrnateExport={getLiveOrnateExport}
        defaultExpandAi={ruleGroupModal.expandAi}
        assignBundleId={ruleGroupModal.assignBundleId}
      />
    ) : null;

  if (import.meta.env.VITEST) {
    (
      globalThis as typeof globalThis & { __ruleGroupsDrawerActions?: DrawerActions }
    ).__ruleGroupsDrawerActions = actionsRef.current;
  }

  if (importModalOpen && blueprint && blueprintService) {
    return (
      <>
        {ruleGroupModalElement}
        {deleteConfirmDialogsElement}
        <EvalCompleteSaveTrigger onEvalComplete={handleEvalComplete} />
        <div className="flex h-full min-h-0 flex-1 flex-col overflow-hidden">
          <ImportRulesTabbedPanel
            blueprintExternalId={blueprint.externalId}
            linkedGroupIds={ruleGroups.map((g) => g.id)}
            linkedBundleIds={ruleBundles.map((b) => b.id)}
            listGlobalGroups={(bp, linked) =>
              blueprintService.listGlobalImportableRuleGroups(bp, linked)
            }
            listGlobalBundles={(bp, linked) =>
              blueprintService.listGlobalImportableRuleBundlesWithGroupIds(bp, linked)
            }
            onImportGroup={handleImportGroup}
            onImportBundle={handleImportBundle}
            onClose={() => setImportModalOpen(false)}
          />
        </div>
      </>
    );
  }

  if (selectedBundleId) {
    const bundle = ruleBundles.find((b) => b.id === selectedBundleId);
    if (!bundle) {
      return (
        <>
          {ruleGroupModalElement}
          {deleteConfirmDialogsElement}
          <EvalCompleteSaveTrigger onEvalComplete={handleEvalComplete} />
          <div>
            <Flex
              alignItems="center"
              justifyContent="center"
              className="min-h-[120px] w-full gap-2 p-6 text-[var(--cogs-text-color-secondary)]"
            >
              <Icon type="Loader" />
              <span>Loading bundle…</span>
            </Flex>
          </div>
        </>
      );
    }
    return (
      <>
        {ruleGroupModalElement}
        {deleteConfirmDialogsElement}
        <EvalCompleteSaveTrigger onEvalComplete={handleEvalComplete} />
        <div>
          <RuleBundleDrawer
            bundle={bundle}
            allRuleGroups={ruleGroups}
            hasEditAccess={hasEditAccess}
            onUpdate={handleBundleUpdate}
            onBack={() => setSelectedBundleId(undefined)}
            onRemoveGroupFromBundle={(gid) => handleRemoveGroupFromBundle(bundle.id, gid)}
            onAssignGroupToBundle={(gid) => handleAssignGroupToBundle(bundle.id, gid)}
            onCreateNewRuleGroupInBundle={() => handleCreateNewRuleGroupInBundle(bundle.id)}
            onEditRuleGroupInBundle={
              hasEditAccess ? (group) => openRuleGroupModal(group.id) : undefined
            }
            onFinish={() => setSelectedBundleId(undefined)}
          />
        </div>
      </>
    );
  }

  return (
    <>
      {ruleGroupModalElement}
      {deleteConfirmDialogsElement}
      <EvalCompleteSaveTrigger onEvalComplete={handleEvalComplete} />
      <div>
        <div className="relative">
          <Title level={3} className="px-4 pt-6 pb-2">
            Manage Rules
          </Title>
          <RuleStatus saving={explicitSaveInProgress} />
        </div>
        <p className="m-0 px-4 pb-3 text-xs text-muted-foreground">{soloHint}</p>

        {hasEditAccess && blueprintService && (
          <Flex gap={8} className="flex-wrap px-4 pb-3">
            <Button type="secondary" size="small" onClick={() => setImportModalOpen(true)}>
              Import
            </Button>
          </Flex>
        )}

        <div className="mb-2.5 flex min-h-5 items-center justify-between gap-2 px-4 pt-1">
          <SectionHeaderLabel
            label="Bundles"
            help={RULE_BUNDLE_SECTION_HELP}
            ariaLabel="About rule bundles"
          />
          {hasEditAccess && (
            <Button
              type="primary"
              size="small"
              icon="Add"
              aria-label="New bundle"
              title="New bundle"
              className="!inline-flex !h-[22px] !min-h-0 !w-[22px] !min-w-0 !items-center !justify-center !rounded-full !border-none !p-0 !text-[0px] transition-colors duration-150 [&_.cogs-icon]:!w-[14px] [&_svg]:h-[14px] [&_svg]:w-[14px]"
              onClick={handleNewBundle}
            />
          )}
        </div>
        <EmptyState visible={ruleBundles.length === 0} message="No bundles" icon="Folder" />
        {ruleBundles.map((bundle) => (
          <BundleRow
            key={bundle.id}
            bundle={bundle}
            groups={ruleGroups}
            scopeView={scopeView}
            isOpen={openBundles[bundle.id] !== false}
            openGroups={openGroups}
            hasEditAccess={hasEditAccess}
            explicitSaveInProgress={explicitSaveInProgress}
            evaluatingId={evaluatingToggleId}
            highlightedGroupId={highlightedGroupId}
            actionsRef={actionsRef}
          />
        ))}

        <div className="mt-3 mb-2.5 flex min-h-5 items-center justify-between gap-2 px-4 pt-1">
          <SectionHeaderLabel
            label="Rule groups"
            help={RULE_GROUP_SECTION_HELP}
            ariaLabel="About rule groups"
          />
          {hasEditAccess && (
            <Button
              type="primary"
              size="small"
              icon="Add"
              aria-label="New rule group"
              title="New rule group"
              className="!inline-flex !h-[22px] !min-h-0 !w-[22px] !min-w-0 !items-center !justify-center !rounded-full !border-none !p-0 !text-[0px] transition-colors duration-150 [&_.cogs-icon]:!w-[14px] [&_svg]:h-[14px] [&_svg]:w-[14px]"
              onClick={handleNewRuleGroup}
            />
          )}
        </div>
        <EmptyState
          visible={ungroupedGroups.length === 0}
          message="No rule groups"
          icon="Function"
        />
        {ungroupedGroups.map((r) => (
          <UngroupedGroupRow
            key={r.id}
            group={r}
            scopeView={scopeView}
            isOpen={openGroups[r.id] !== false}
            hasEditAccess={hasEditAccess}
            explicitSaveInProgress={explicitSaveInProgress}
            evaluatingId={evaluatingToggleId}
            highlightedGroupId={highlightedGroupId}
            actionsRef={actionsRef}
          />
        ))}

        <RuleEvalIssuesPanel />
      </div>
    </>
  );
};

/**
 * Memoized — takes no props and all state comes from Recoil atoms,
 * so Blueprint.tsx re-renders (e.g. setRuleGroupResults, setBlueprint)
 * do not cascade into this 400+ node tree.
 */
export const RuleGroupsDrawer = memo(RuleGroupsDrawerInner);
