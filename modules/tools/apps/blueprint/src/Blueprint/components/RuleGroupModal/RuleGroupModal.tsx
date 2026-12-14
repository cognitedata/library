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
import { AtlasAgentService } from "@/services/atlas-agent/atlasAgent";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import { Button, Flex, Icon, Modal, Switch, Tooltip } from "@cognite/cogs.js";
import type { CogniteClient } from "@cognite/sdk";
import { IconSparkles } from "@tabler/icons-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useRecoilValue } from "recoil";
import styled, { createGlobalStyle } from "styled-components";

import {
  type AiApplyMeta,
  CREATE_RULE_AI_TASK_PREFIX,
  aiDraftsToRules,
  detectTargetHint,
  extractAiApplyMeta,
  pendingActionToDrafts,
  scopeDraftFromAiMeta,
} from "./ruleGroupAiUtils";
const ModalBody = styled.div`
  display: flex;
  flex-direction: column;
  gap: 16px;
  max-height: min(85vh, 820px);
  overflow-y: auto;
`;

const ModalNameRow = styled(Flex)`
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  min-width: 0;
`;

const ModalNameField = styled.div`
  flex: 1 1 auto;
  min-width: 0;
`;

const GlobalToggleLabel = styled.span`
  font-size: 12px;
  line-height: 1;
  color: var(--cogs-text-color-secondary);
  white-space: nowrap;
`;

const GlobalToggleLabelGroup = styled(Flex)`
  align-items: center;
  gap: 4px;
  flex-shrink: 0;
`;

const GlobalToggleInfoButton = styled.span`
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  line-height: 1;
  color: var(--cogs-text-color-secondary, #6b7280);
  cursor: help;
`;

const GLOBAL_LIBRARY_TOGGLE_HELP =
  "When enabled, this rule group is saved to the global rule library. Other blueprints can import and reuse it from Import from library in the Rules sidebar.";

const GuidanceText = styled.p`
  margin: 0;
  font-size: 13px;
  line-height: 1.5;
  color: var(--cogs-text-color-secondary);
`;

const AiSection = styled.div`
  border: 1px solid #e5e7eb;
  border-radius: 8px;
  padding: 12px;
  background: #f9fafb;
`;

const AiExpandedBody = styled.div`
  display: flex;
  flex-direction: column;
  gap: 10px;
  margin-top: 10px;
`;

const AiPromptTextarea = styled.textarea`
  width: 100%;
  box-sizing: border-box;
  padding: 10px;
  font-size: 14px;
  border-radius: 4px;
  border: 1px solid #d1d5db;
  resize: vertical;
  min-height: 72px;
  font-family: inherit;
`;

const AiPromptTips = styled.div`
  margin: 0;
  font-size: 12px;
  line-height: 1.45;
  color: var(--cogs-text-color-secondary, #6b7280);

  strong {
    font-weight: 600;
    color: var(--cogs-text-color-primary, #374151);
  }

  ul {
    margin: 6px 0 0;
    padding-left: 18px;
  }

  li + li {
    margin-top: 4px;
  }

  p {
    margin: 8px 0 0;
  }
`;

const ErrorBox = styled.div`
  padding: 10px 12px;
  border-radius: 4px;
  background: #fee2e2;
  border-left: 4px solid #ef4444;
  font-size: 13px;
  color: #991b1b;
`;

const RULE_GROUP_MODAL_CLASS = "rule-group-modal";
/** Given to this modal's tooltips, which render in the tooltip layer outside the modal. */
const RULE_GROUP_MODAL_TOOLTIP_CLASS = "rule-group-modal-tooltip";

const RuleGroupModalHeaderStyle = createGlobalStyle`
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

  const agentServiceRef = useRef<AtlasAgentService | null>(null);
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
    agentServiceRef.current = null;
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

    agentServiceRef.current ??= new AtlasAgentService(sdk, agentId, {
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

    try {
      await agentServiceRef.current.sendMessageStreaming(messageBody, undefined, undefined, () => {
        // optional stream chunks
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
      <RuleGroupModalHeaderStyle />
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
        <ModalBody>
          <ModalNameRow>
            <ModalNameField>
              <EditableInput
                value={draftGroup.name}
                onValueChange={(nextName) => setDraftGroup((g) => ({ ...g, name: nextName }))}
                pencilAriaLabel="Edit rule group name"
              />
            </ModalNameField>
            {showGlobalToggle && (
              <Flex alignItems="center" gap={8} style={{ flexShrink: 0 }}>
                <GlobalToggleLabelGroup>
                  <GlobalToggleLabel>Add to global library</GlobalToggleLabel>
                  <Tooltip content={GLOBAL_LIBRARY_TOGGLE_HELP} wrapped maxWidth={280}>
                    <GlobalToggleInfoButton
                      role="img"
                      aria-label="About the add to global library toggle"
                    >
                      <Icon type="Info" size={12} />
                    </GlobalToggleInfoButton>
                  </Tooltip>
                </GlobalToggleLabelGroup>
                <Switch
                  name="rule-group-is-global"
                  size="small"
                  checked={draftGroup.isGlobal === true}
                  onChange={(on) => setDraftGroup((g) => ({ ...g, isGlobal: on }))}
                />
              </Flex>
            )}
          </ModalNameRow>

          {showAiSection ? (
            <GuidanceText>
              Describe your rule in plain language to generate conditions with AI, then review and
              edit them in the Rules section below.
            </GuidanceText>
          ) : null}

          {showAiSection && (
            <AiSection>
              <Flex alignItems="center" justifyContent="space-between">
                <Flex alignItems="center" gap={6}>
                  <span style={{ fontWeight: 600, fontSize: 13 }}>Describe your rule with AI</span>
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
                <AiExpandedBody>
                  <AiPromptTextarea
                    id="rule-group-ai-prompt"
                    rows={3}
                    value={aiPrompt}
                    onChange={(e) => setAiPrompt(e.target.value)}
                    placeholder='e.g. "Color asset shapes red when criticalRisk > 5 and green when criticalRisk ≤ 5"'
                    disabled={aiLoading}
                  />
                  <AiPromptTips>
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
                  </AiPromptTips>
                  {aiLoading ? (
                    <Flex alignItems="center" gap={8} style={{ padding: "8px 0" }}>
                      <Icon type="Loader" />
                      <span style={{ fontSize: 13, color: "#374151" }}>Generating rule…</span>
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
                  {aiError ? <ErrorBox>{aiError}</ErrorBox> : null}
                </AiExpandedBody>
              )}
            </AiSection>
          )}

          <GuidanceText>
            {showAiSection
              ? "Or build rules manually in the Rules section below."
              : "Build rules manually in the Rules section below."}
          </GuidanceText>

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
        </ModalBody>
      </Modal>
    </TooltipScopeClass.Provider>
  );
}
