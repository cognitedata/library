/**
 * Unified modal for creating and editing rule groups (manual + AI-assisted).
 */

import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  EditableInput,
  RuleGroupDrawer,
  type SelectedShapeForRules,
} from "@/Blueprint/RuleGroupDrawer/RuleGroupDrawer";
import type { PreambleIntent, PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import type { BlueprintActionPreviewSpec } from "@/Blueprint/agent/blueprintAgentTypes";
import { dispatchBlueprintClientTool } from "@/Blueprint/agent/blueprintToolHandlers";
import { BLUEPRINT_CREATE_RULE_TOOLS } from "@/Blueprint/agent/blueprintTools";
import { RuleGroupScopeEditor } from "@/Blueprint/components/RuleGroupScopeEditor/RuleGroupScopeEditor";
import {
  LIBRARY_SCOPE_REASON,
  type RuleGroupScopeChange,
  type RuleGroupScopeDraft,
  applyScopeDraftToGroup,
  isInBulkApplyBundle,
  newGroupScopeDraft,
  scopeChangeFromDraft,
  scopeDraftFromGroup,
  scopeDraftIncompleteReason,
} from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { useScopeCanvas } from "@/Blueprint/components/RuleGroupScopeEditor/useScopeCanvas";
import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import { activeBlueprintAtom, explicitSaveInProgressAtom } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleGroup } from "@/Blueprint/typings";
import { TooltipScopeClass } from "@/cogs-compat/legacy-tooltip";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { OrnateExport } from "@/ornate";
import { runAgentTurn } from "@/services/atlas-agent/cdfHelper";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import { Button, Flex, Icon, Modal, Switch, Tooltip } from "@cognite/cogs.js";
import type { CogniteClient } from "@cognite/sdk";
import { IconSparkles } from "@tabler/icons-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useRecoilValue } from "recoil";

import {
  type AiApplyMeta,
  CREATE_RULE_AI_TASK_PREFIX,
  aiDraftsToRules,
  detectTargetHint,
  extractAiApplyMeta,
  pendingActionToDrafts,
  scopeDraftFromAiMeta,
} from "./ruleGroupAiUtils";

const GLOBAL_LIBRARY_TOGGLE_HELP =
  "When enabled, this rule group is saved to the global rule library. Other blueprints can import and reuse it from Import from library in the Rules sidebar.";

const RULE_GROUP_MODAL_CLASS = "rule-group-modal";
/** Given to this modal's tooltips, which render in the tooltip layer outside the modal. */
const RULE_GROUP_MODAL_TOOLTIP_CLASS = "rule-group-modal-tooltip";

const RULE_GROUP_MODAL_GLOBAL_CSS = `
  .${RULE_GROUP_MODAL_CLASS} .cogs-modal-header {
    font-size: var(--cogs-t3-font-size, 24px);
    font-weight: 600;
    line-height: var(--cogs-t3-line-height, 32px);
    letter-spacing: normal;
    color: var(--cogs-text-color-primary, #111827);
  }
  .${RULE_GROUP_MODAL_TOOLTIP_CLASS} .cogs-tooltip__content {
    display: inline-flex;
    align-items: center;
    line-height: 1;
  }
`;

function isBlueprintActionPreview(d: unknown): d is BlueprintActionPreviewSpec {
  return (
    d != null &&
    typeof d === "object" &&
    !Array.isArray(d) &&
    (d as { type?: string }).type === "blueprintActionPreview"
  );
}

export type RuleGroupModalApplyMeta = {
  isNew: boolean;
  bundleId?: string;
  aiMeta?: AiApplyMeta;
};

/** The scope a group's editor opens with: the selection's for a new group, the saved one else. */
function openingScopeDraft(
  group: RuleGroup,
  isNew: boolean,
  canvas: ReturnType<typeof useScopeCanvas>,
  blueprint: BlueprintDefinition | undefined
): RuleGroupScopeDraft {
  if (isNew) return newGroupScopeDraft(canvas?.selection ?? []);
  return scopeDraftFromGroup(group, {
    shapes: canvas?.shapes,
    shapeRuleGroups: blueprint?.shapeRuleGroups,
  });
}

export type RuleGroupModalProps = {
  visible: boolean;
  onClose: () => void;
  /** Draft group being edited — may not exist in blueprint yet when isNew. */
  draftGroup: RuleGroup;
  isNew: boolean;
  /**
   * Saves the group. Its tags already hold the scope chosen in "Applies to"; `scopeChange` says
   * what that does to explicit assignments (undefined: leave them).
   */
  onApply: (
    group: RuleGroup,
    scopeChange: RuleGroupScopeChange | undefined,
    meta: RuleGroupModalApplyMeta
  ) => void;
  onSaveGlobal?: (group: RuleGroup) => Promise<void> | void;
  /** Canvas selection; a new rule's data source starts from its kind. */
  selectedShape?: SelectedShapeForRules;
  hasEditAccess?: boolean;
  sdk?: CogniteClient | null;
  agentId?: string;
  buildContextPreamble?: (intent: PreambleIntent, targetHint?: PreambleTargetHint) => string;
  getLiveOrnateExport?: () => OrnateExport | undefined;
  /** When set, overrides default expand behavior (expanded for new groups, collapsed for edit). */
  defaultExpandAi?: boolean;
  assignBundleId?: string;
};

export function RuleGroupModal({
  visible,
  onClose,
  draftGroup: initialDraftGroup,
  isNew,
  onApply,
  onSaveGlobal,
  selectedShape,
  hasEditAccess = true,
  sdk,
  agentId,
  buildContextPreamble,
  getLiveOrnateExport,
  defaultExpandAi,
  assignBundleId,
}: RuleGroupModalProps) {
  const expandAiOnOpen = defaultExpandAi ?? isNew;

  const { config: appDmConfig } = useAppConfig();
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const explicitSaveInProgress = useRecoilValue(explicitSaveInProgressAtom);
  const evaluation = useRecoilValue(latestRuleEvaluationAtom);
  const isSuperUser = useIsSuperUser();

  const [draftGroup, setDraftGroup] = useState<RuleGroup>(initialDraftGroup);
  const [aiExpanded, setAiExpanded] = useState(expandAiOnOpen);
  const [aiPrompt, setAiPrompt] = useState("");
  const [aiLoading, setAiLoading] = useState(false);
  const [aiError, setAiError] = useState<string | null>(null);
  const [aiMeta, setAiMeta] = useState<AiApplyMeta | undefined>();
  const [expandRuleId, setExpandRuleId] = useState<string | undefined>();
  const [applyWorking, setApplyWorking] = useState(false);
  const scopeCanvas = useScopeCanvas();
  const scopeCanvasRef = useRef(scopeCanvas);
  scopeCanvasRef.current = scopeCanvas;
  const [scopeDraft, setScopeDraft] = useState<RuleGroupScopeDraft>(() =>
    openingScopeDraft(initialDraftGroup, isNew, scopeCanvas, blueprint)
  );
  /** The scope as the editor opened with it: what "dirty" and the move to "All" compare with. */
  const openingScopeRef = useRef(scopeDraft);
  const draftRuleGroups = useMemo(() => [draftGroup], [draftGroup]);
  const viewKinds = useRuleViewKinds(draftRuleGroups);

  const generateAbortedRef = useRef(false);
  const lastAiPreviewRef = useRef<BlueprintActionPreviewSpec | null>(null);
  const ctxRef = useRef({
    blueprint: blueprint ?? undefined,
    evaluation: evaluation ?? undefined,
    appDmConfig,
  });

  useEffect(() => {
    ctxRef.current = {
      blueprint: blueprint ?? undefined,
      evaluation: evaluation ?? undefined,
      appDmConfig,
    };
  }, [blueprint, evaluation, appDmConfig]);

  useEffect(() => {
    if (!visible) return;
    setDraftGroup(initialDraftGroup);
    setAiExpanded(expandAiOnOpen);
    setAiPrompt("");
    setAiError(null);
    setAiMeta(undefined);
    setApplyWorking(false);
    const opening = openingScopeDraft(
      initialDraftGroup,
      isNew,
      scopeCanvasRef.current,
      ctxRef.current.blueprint
    );
    openingScopeRef.current = opening;
    setScopeDraft(opening);
    generateAbortedRef.current = false;
  }, [visible, initialDraftGroup, expandAiOnOpen, isNew]);

  const handleClose = useCallback(() => {
    if (aiLoading) return;
    onClose();
  }, [aiLoading, onClose]);

  const runAiGenerate = useCallback(async () => {
    if (!sdk || !agentId || !buildContextPreamble) {
      setAiError("AI is not available (missing SDK or agent).");
      return;
    }
    const raw = aiPrompt.trim();
    if (!raw) return;

    setAiError(null);
    generateAbortedRef.current = false;
    lastAiPreviewRef.current = null;
    setAiLoading(true);

    const targetHint = detectTargetHint(raw);
    const messageBody = `${buildContextPreamble("write", targetHint)}\n\n${CREATE_RULE_AI_TASK_PREFIX}\n\n---\n\n${raw}`;

    try {
      await runAgentTurn({
        client: sdk,
        agentId,
        userMessage: messageBody,
        extraClientTools: BLUEPRINT_CREATE_RULE_TOOLS,
        routeClientTool: async (
          toolName: string,
          args: Record<string, unknown>
        ): Promise<ToolExecutionResult | null> => {
          const c = ctxRef.current;
          const result = await dispatchBlueprintClientTool(toolName, args, {
            blueprint: c.blueprint,
            evaluation: c.evaluation,
            appDmConfig: c.appDmConfig,
            sdk,
            getLiveOrnateExport,
          });
          const d = result?.data?.[0];
          if (result && isBlueprintActionPreview(d) && d.actionType === "createRuleGroup") {
            lastAiPreviewRef.current = d;
          }
          return result;
        },
      });
    } catch (e) {
      if (!generateAbortedRef.current) {
        setAiError(e instanceof Error ? e.message : "Generation failed.");
      }
      setAiLoading(false);
      return;
    }

    if (generateAbortedRef.current) {
      setAiLoading(false);
      return;
    }

    const previewSpec = lastAiPreviewRef.current as BlueprintActionPreviewSpec | null;
    if (!previewSpec) {
      setAiError(
        "The assistant did not return a creatable rule group. Try being more specific, e.g. name the property and conditions."
      );
      setAiLoading(false);
      return;
    }

    const preview = previewSpec.preview as Record<string, unknown> | undefined;
    const groupName = preview?.name != null ? String(preview.name).trim() : draftGroup.name;
    const drafts = pendingActionToDrafts(previewSpec.pendingAction);
    const rules = aiDraftsToRules(drafts);

    setDraftGroup((prev) => ({
      ...prev,
      name: groupName || prev.name,
      rules,
    }));
    setExpandRuleId(undefined);
    const meta = extractAiApplyMeta(preview);
    setAiMeta(meta);
    // The AI's target is shown in "Applies to" before anything is created.
    setScopeDraft((current) => scopeDraftFromAiMeta(current, meta, scopeCanvasRef.current?.shapes));
    setAiLoading(false);
  }, [sdk, agentId, buildContextPreamble, aiPrompt, getLiveOrnateExport, draftGroup.name]);

  const cancelAiGenerate = useCallback(() => {
    generateAbortedRef.current = true;
    setAiLoading(false);
  }, []);

  const handleDrawerUpdate = useCallback((next: RuleGroup) => {
    setDraftGroup(next);
  }, []);

  const scopeReadOnlyReason = !hasEditAccess
    ? "View only"
    : draftGroup.isGlobal === true && !onSaveGlobal
      ? LIBRARY_SCOPE_REASON
      : undefined;
  // A group in a bulk-apply bundle applies to all whatever its tags; its scope stays as saved.
  const scopeLocked =
    Boolean(scopeReadOnlyReason) || isInBulkApplyBundle(blueprint ?? undefined, draftGroup.id);
  const scopeIncompleteReason = scopeLocked ? undefined : scopeDraftIncompleteReason(scopeDraft);

  const handleApply = useCallback(async () => {
    if (applyWorking || explicitSaveInProgress) return;
    const nameTrim = draftGroup.name.trim();
    if (!nameTrim) return;

    if (scopeIncompleteReason) return;

    setApplyWorking(true);
    try {
      const scoped = scopeLocked ? draftGroup : applyScopeDraftToGroup(draftGroup, scopeDraft);
      if (onSaveGlobal) {
        await onSaveGlobal({ ...scoped, name: nameTrim, isGlobal: true });
        onClose();
        return;
      }

      onApply(
        { ...scoped, name: nameTrim, enabled: draftGroup.enabled ?? true },
        scopeLocked
          ? undefined
          : scopeChangeFromDraft(scopeDraft, isNew ? undefined : openingScopeRef.current.mode),
        { isNew, bundleId: assignBundleId, aiMeta }
      );
      onClose();
    } finally {
      setApplyWorking(false);
    }
  }, [
    applyWorking,
    explicitSaveInProgress,
    draftGroup,
    scopeIncompleteReason,
    scopeLocked,
    scopeDraft,
    onSaveGlobal,
    onApply,
    isNew,
    assignBundleId,
    aiMeta,
    onClose,
  ]);

  const applyLabel = onSaveGlobal
    ? "Save to Library"
    : isNew
      ? "Create rule group"
      : "Save rule group";
  const title = isNew ? "Create rule group" : "Edit rule group";
  const canApply =
    draftGroup.name.trim().length > 0 &&
    !applyWorking &&
    !explicitSaveInProgress &&
    !scopeIncompleteReason;
  /** Saving is the only thing stopping Apply (not an empty name). */
  const savingBlocksApply =
    explicitSaveInProgress && draftGroup.name.trim().length > 0 && !applyWorking;

  const showAiSection = Boolean(sdk && agentId && buildContextPreamble && hasEditAccess);
  const showGlobalToggle = isSuperUser && !onSaveGlobal && hasEditAccess;

  return (
    <TooltipScopeClass.Provider value={RULE_GROUP_MODAL_TOOLTIP_CLASS}>
      <style>{RULE_GROUP_MODAL_GLOBAL_CSS}</style>
      <Modal
        visible={visible}
        onCancel={handleClose}
        className={RULE_GROUP_MODAL_CLASS}
        title={title}
        width={920}
        footer={[
          <Button key="cancel" type="ghost" onClick={handleClose} disabled={aiLoading}>
            Cancel
          </Button>,
          <DisabledReasonTooltip key="apply" reason={savingBlocksApply && "Saving…"}>
            <Button
              type="primary"
              onClick={() => void handleApply()}
              disabled={!canApply}
              loading={applyWorking}
              busyLabel="Saving…"
            >
              {applyLabel}
            </Button>
          </DisabledReasonTooltip>,
        ]}
      >
        <div className="flex max-h-[min(85vh,820px)] flex-col gap-4 overflow-y-auto">
          <div className="flex min-w-0 items-center justify-between gap-4">
            <div className="min-w-0 flex-auto">
              <EditableInput
                value={draftGroup.name}
                onValueChange={(nextName) => setDraftGroup((g) => ({ ...g, name: nextName }))}
                pencilAriaLabel="Edit rule group name"
              />
            </div>
            {showGlobalToggle && (
              <Flex alignItems="center" gap={8} className="shrink-0">
                <div className="flex shrink-0 items-center gap-1">
                  <span className="whitespace-nowrap text-xs leading-none text-[var(--cogs-text-color-secondary)]">
                    Add to global library
                  </span>
                  <Tooltip content={GLOBAL_LIBRARY_TOGGLE_HELP} wrapped maxWidth={280}>
                    <span
                      className="inline-flex shrink-0 cursor-help items-center justify-center leading-none text-[var(--cogs-text-color-secondary,#6b7280)]"
                      role="img"
                      aria-label="About the add to global library toggle"
                    >
                      <Icon type="Info" size={12} />
                    </span>
                  </Tooltip>
                </div>
                <Switch
                  name="rule-group-is-global"
                  size="small"
                  checked={draftGroup.isGlobal === true}
                  onChange={(on) => setDraftGroup((g) => ({ ...g, isGlobal: on }))}
                />
              </Flex>
            )}
          </div>

          {showAiSection ? (
            <p className="m-0 text-[13px] leading-[1.5] text-[var(--cogs-text-color-secondary)]">
              Describe your rule in plain language to generate conditions with AI, then review and
              edit them in the Rules section below.
            </p>
          ) : null}

          {showAiSection && (
            <div className="rounded-lg border border-gray-200 bg-gray-50 p-3">
              <Flex alignItems="center" justifyContent="space-between">
                <Flex alignItems="center" gap={6}>
                  <span className="text-[13px] font-semibold">Describe your rule with AI</span>
                  <IconSparkles size={16} color="#2563eb" aria-hidden />
                </Flex>
                <Button
                  type="ghost"
                  size="small"
                  icon={aiExpanded ? "ChevronUp" : "ChevronDown"}
                  aria-label={aiExpanded ? "Collapse AI section" : "Expand AI section"}
                  onClick={() => setAiExpanded((e) => !e)}
                />
              </Flex>
              {aiExpanded && (
                <div className="mt-2.5 flex flex-col gap-2.5">
                  <textarea
                    id="rule-group-ai-prompt"
                    rows={3}
                    className="box-border min-h-[72px] w-full resize-y rounded border border-gray-300 p-2.5 font-[inherit] text-sm"
                    value={aiPrompt}
                    onChange={(e) => setAiPrompt(e.target.value)}
                    placeholder='e.g. "Color asset shapes red when criticalRisk > 5 and green when criticalRisk ≤ 5"'
                    disabled={aiLoading}
                  />
                  <div className="m-0 text-xs leading-[1.45] text-[var(--cogs-text-color-secondary,#6b7280)] [&_li+li]:mt-1 [&_p]:mt-2 [&_p]:mb-0 [&_strong]:font-semibold [&_strong]:text-[var(--cogs-text-color-primary,#374151)] [&_ul]:mt-1.5 [&_ul]:mb-0 [&_ul]:pl-[18px]">
                    <strong>How to structure your prompt</strong>
                    <ul>
                      <li>
                        Say whether the rule applies to <strong>asset</strong> or{" "}
                        <strong>timeseries</strong> shapes.
                      </li>
                      <li>Name the property, threshold, or comparison you want evaluated.</li>
                      <li>
                        Include a fill colour for each outcome, with an explicit{" "}
                        <strong>otherwise</strong> or <strong>else</strong> branch.
                      </li>
                      <li>
                        For related data, name the relationship and filter (e.g. linked work orders
                        where status is COMP).
                      </li>
                    </ul>
                    <p>
                      <strong>Asset:</strong> Color asset shapes red when operatingPressure &gt;
                      1500, else green.
                    </p>
                    <p>
                      <strong>Timeseries:</strong> Color timeseries shapes red when latest_value
                      &gt; 50, else green.
                    </p>
                    <p>
                      <strong>Relation:</strong> Color asset tags red if any linked work order has
                      status COMP, else green.
                    </p>
                  </div>
                  {aiLoading ? (
                    <Flex alignItems="center" gap={8} className="py-2">
                      <Icon type="Loader" />
                      <span className="text-[13px] text-gray-700">Generating rule…</span>
                      <Button type="ghost" size="small" onClick={cancelAiGenerate}>
                        Cancel
                      </Button>
                    </Flex>
                  ) : (
                    <Button
                      type="primary"
                      size="small"
                      disabled={!aiPrompt.trim()}
                      onClick={() => void runAiGenerate()}
                    >
                      Generate
                    </Button>
                  )}
                  {aiError ? (
                    <div className="rounded border-l-4 border-red-500 bg-red-100 px-3 py-2.5 text-[13px] text-red-800">
                      {aiError}
                    </div>
                  ) : null}
                </div>
              )}
            </div>
          )}

          <p className="m-0 text-[13px] leading-[1.5] text-[var(--cogs-text-color-secondary)]">
            {showAiSection
              ? "Or build rules manually in the Rules section below."
              : "Build rules manually in the Rules section below."}
          </p>

          <RuleGroupScopeEditor
            group={draftGroup}
            draft={scopeDraft}
            onChange={setScopeDraft}
            kinds={viewKinds}
            canvas={scopeCanvas}
            ruleBundles={blueprint?.ruleBundles}
            readOnlyReason={scopeReadOnlyReason}
            onShowOnBlueprint={() => {
              // Close only when nothing would be lost, so the selection can be seen.
              const unchanged =
                !isNew &&
                draftGroup === initialDraftGroup &&
                scopeDraft === openingScopeRef.current;
              if (unchanged) handleClose();
            }}
          />

          <RuleGroupDrawer
            embedded
            ruleGroup={draftGroup}
            selectedShape={selectedShape}
            hasEditAccess={hasEditAccess}
            onSaveGlobal={onSaveGlobal}
            expandRuleId={expandRuleId}
            onUpdate={handleDrawerUpdate}
            onFinish={handleClose}
          />
        </div>
      </Modal>
    </TooltipScopeClass.Provider>
  );
}
