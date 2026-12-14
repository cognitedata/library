import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import type { PreambleIntent, PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import { buildBlueprintRichPreamble } from "@/Blueprint/agent/blueprintToolHandlers";
import {
  normalizeNewRuleFillOpacity,
  normalizeRelationRuleFillOpacity,
} from "@/Blueprint/agent/ruleFillOpacity";
import { ServiceContext } from "@/Blueprint/providers/service-context";
import { activeBlueprintAtom, mirrorToggledGraphOntoPending } from "@/Blueprint/state";
import type { BlueprintDefinition, PropertyBinding, Rule, RuleOutput } from "@/Blueprint/typings";
import { assignRuleGroupByTarget } from "@/Blueprint/utils/assignRuleGroupByTarget";
import { resolveRuleDisplayName } from "@/Blueprint/utils/rule-expression-label";
import { setRuleGroupScope } from "@/Blueprint/utils/rule-targeting";
import { ruleToggleScope, storeRuleToggles } from "@/Blueprint/utils/rule-toggle-storage";
import { reconcileToggleHierarchy } from "@/Blueprint/utils/rule-toggle-utils";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { OrnateExport } from "@/ornate";
import { useCallback, useContext, useEffect, useMemo, useRef } from "react";
import { useRecoilCallback, useRecoilValue } from "recoil";
import { v4 as uuid } from "uuid";

export type BlueprintAgentActions = {
  createRuleGroup: (
    name: string,
    rules: Array<{
      name?: string;
      expression: string;
      fill: string;
      stroke?: string;
      strokeWidth?: number;
      text?: string;
      propertyBinding: PropertyBinding;
      /** Relation view for reverse-direct relation rules (e.g. WorkOrder view). */
      relationView?: { space: string; externalId: string; version: string };
      /** Property on the relation view that references the asset (e.g. "asset"). */
      relationLinkProperty?: string;
      /** Optional filter for ANY/ALL aggregations on related instances. */
      relationFilterCondition?: string;
    }>,
    bundleName?: string
  ) => BlueprintDefinition | undefined;
  createRuleBundle: (
    name: string,
    description: string | undefined,
    bulkApply: boolean | undefined,
    ruleGroupIds: string[]
  ) => void;
  /**
   * Sets where a group applies: every resource ("all…" targets) or the given resources
   * ("specific", their externalIds). Scope is the group's tags, as everywhere else.
   */
  assignRuleGroup: (
    ruleGroupId: string,
    target: "all_asset_shapes" | "all_timeseries_shapes" | "all" | "specific",
    resourceExternalIds?: string[]
  ) => void;
  toggleRuleGroup: (ruleGroupId: string, enabled: boolean) => void;
  toggleRuleBundle: (bundleId: string, enabled: boolean) => void;
  unlinkRuleGroup: (ruleGroupId: string) => void;
  updateRule: (
    ruleGroupId: string,
    ruleIndex: number,
    patch: { expression?: string; fill?: string; text?: string }
  ) => void;
};

export type UseBlueprintAgentContextOptions = {
  /** Live Konva export; when set, assign uses these shapes so the atom does not lag the canvas. */
  getLiveOrnateExport?: () => OrnateExport | undefined;
};

/**
 * Blueprint agent write actions must always produce a **new** `BlueprintDefinition`
 * reference (and new arrays/objects for changed branches). `activeBlueprintAtom` uses
 * `dangerouslyAllowMutability: true`, so in-place mutation + `set(prev)` with the same
 * reference does not notify subscribers — evaluation and the canvas would not update.
 */
export function useBlueprintAgentContext(options: UseBlueprintAgentContextOptions = {}): {
  buildContextPreamble: (intent: PreambleIntent, targetHint?: PreambleTargetHint) => string;
  actions: BlueprintAgentActions;
} {
  const { getLiveOrnateExport } = options;
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const evaluation = useRecoilValue(latestRuleEvaluationAtom);
  const { config: appDmConfig } = useAppConfig();
  const preambleCacheRef = useRef<Partial<Record<"default" | "report", string>>>({});

  useEffect(() => {
    preambleCacheRef.current = {};
  }, [blueprint?.externalId ?? blueprint?.id, evaluation]);

  const buildContextPreamble = useCallback(
    (intent: PreambleIntent, targetHint: PreambleTargetHint = "both"): string => {
      const bp = blueprint;
      if (!bp) {
        return "[Blueprint Context]\nNo blueprint loaded.\n[End Context]";
      }
      if (intent === "write" || targetHint !== "both") {
        return buildBlueprintRichPreamble(
          bp,
          evaluation ?? undefined,
          appDmConfig,
          intent,
          targetHint
        );
      }
      const cacheKey = intent as "default" | "report";
      const cached = preambleCacheRef.current[cacheKey];
      if (cached) return cached;
      const built = buildBlueprintRichPreamble(
        bp,
        evaluation ?? undefined,
        appDmConfig,
        intent,
        targetHint
      );
      preambleCacheRef.current[cacheKey] = built;
      return built;
    },
    [blueprint, evaluation, appDmConfig]
  );

  // Optional: the agent also runs where no signed-in user exists (tests, stories). Without one
  // the choice is applied but not remembered for the next open.
  const service = useContext(ServiceContext);
  const client = service?.client;
  const user = service?.user;

  const applyToBlueprint = useRecoilCallback(
    ({ set }) =>
      (
        updater: (b: BlueprintDefinition) => BlueprintDefinition,
        applied: { prev?: BlueprintDefinition; next?: BlueprintDefinition }
      ) => {
        set(activeBlueprintAtom, (prev) => {
          if (!prev) return prev;
          applied.prev = prev;
          applied.next = updater(prev);
          return applied.next;
        });
      },
    []
  );

  /**
   * Applies an agent change to the active blueprint. When it changes which rule groups or bundles
   * exist or are on, that is the user's choice like a click on a switch: it is remembered for the
   * next open, and a structural snapshot still waiting for Recoil follows it. (Recoil runs the
   * updater once the callback has returned, so this looks at the result afterwards.)
   */
  const runOnBlueprint = useCallback(
    (updater: (b: BlueprintDefinition) => BlueprintDefinition) => {
      const applied: { prev?: BlueprintDefinition; next?: BlueprintDefinition } = {};
      applyToBlueprint(updater, applied);
      const { prev, next } = applied;
      if (
        next &&
        (next.ruleGroups !== prev?.ruleGroups || next.ruleBundles !== prev?.ruleBundles)
      ) {
        mirrorToggledGraphOntoPending(next);
        storeRuleToggles(ruleToggleScope(client, user, next.externalId), next);
      }
    },
    [applyToBlueprint, client, user]
  );

  const actions: BlueprintAgentActions = useMemo(
    () => ({
      createRuleGroup: (name, rules, bundleName) => {
        let committed: BlueprintDefinition | undefined;
        runOnBlueprint((prev) => {
          const groupId = uuid();
          const newRules: Rule<RuleOutput>[] = rules.map((r) => {
            const propertyBinding = [
              r.relationView && r.relationLinkProperty
                ? {
                    ...r.propertyBinding,
                    relationType: "reverse_direct" as const,
                    relationView: r.relationView,
                    relationLinkProperty: r.relationLinkProperty,
                    ...(r.relationFilterCondition
                      ? { relationFilterCondition: r.relationFilterCondition }
                      : {}),
                  }
                : { ...r.propertyBinding },
            ];
            const ruleName = resolveRuleDisplayName(r.name, r.expression, propertyBinding);
            return {
              id: uuid(),
              type: "single",
              expression: r.expression,
              ...(ruleName ? { name: ruleName } : {}),
              output: {
                fill:
                  r.relationView && r.relationLinkProperty
                    ? normalizeRelationRuleFillOpacity(r.fill)
                    : normalizeNewRuleFillOpacity(r.fill),
                stroke: r.stroke,
                strokeWidth: r.strokeWidth,
                text: r.text,
              },
              propertyBinding,
            };
          });
          const newGroup = {
            id: groupId,
            name,
            rules: newRules,
            enabled: true,
          };
          const ruleGroups = [...(prev.ruleGroups || []), newGroup];
          const bundles = prev.ruleBundles || [];
          const bn = bundleName?.trim();
          const ruleBundles = bn
            ? bundles.map((b) => {
                const matches = b.name === bn || b.name.trim().toLowerCase() === bn.toLowerCase();
                if (!matches) return b;
                return { ...b, ruleGroupIds: [...(b.ruleGroupIds || []), groupId] };
              })
            : [...bundles];
          committed = { ...prev, ruleGroups, ruleBundles };
          return committed;
        });
        return committed;
      },
      createRuleBundle: (name, description, bulkApply, ruleGroupIds) => {
        runOnBlueprint((prev) => ({
          ...prev,
          ruleBundles: [
            ...(prev.ruleBundles || []),
            {
              id: uuid(),
              name,
              description,
              ruleGroupIds: [...ruleGroupIds],
              bulkApply: bulkApply === true,
              enabled: true,
            },
          ],
        }));
      },
      assignRuleGroup: (ruleGroupId, target, resourceExternalIds) => {
        const specific = target === "specific";
        // A specific target with nothing in it would clear the tags, which means "all".
        if (specific && !(resourceExternalIds ?? []).some((id) => id.trim())) return;
        let changedId: string | undefined;
        runOnBlueprint((prev) => {
          changedId = prev.externalId;
          const live = getLiveOrnateExport?.();
          const ornateShapes: OrnateExport =
            live !== undefined && live !== null ? live : prev.ornateShapes;
          // Scope is the group's tags, written the one way every path writes them: "all" clears
          // them (the group's rules decide whether that means assets, time series or both), a
          // specific target becomes them. Linked shapes' assignments follow from the scope (the
          // page keeps them derived); for "all", every shape also gets the explicit assignment
          // older app versions read.
          return {
            ...prev,
            ornateShapes,
            ruleGroups: (prev.ruleGroups ?? []).map((g) =>
              g.id === ruleGroupId
                ? setRuleGroupScope(g, specific ? (resourceExternalIds ?? []) : "all")
                : g
            ),
            shapeRuleGroups: specific
              ? (prev.shapeRuleGroups ?? {})
              : assignRuleGroupByTarget(
                  prev.shapeRuleGroups ?? {},
                  ornateShapes,
                  ruleGroupId,
                  target
                ),
          };
        });
        // Where a group applies is the user's edit, like a change made in the Rules drawer.
        if (changedId) service?.blueprintService?.markUserEdit?.(changedId);
      },
      toggleRuleGroup: (ruleGroupId, enabled) => {
        runOnBlueprint((prev) => {
          const nextGroups = (prev.ruleGroups || []).map((g) =>
            g.id === ruleGroupId ? { ...g, enabled } : g
          );
          const reconciled = reconcileToggleHierarchy(nextGroups, prev.ruleBundles || []);
          return {
            ...prev,
            ruleGroups: reconciled.ruleGroups,
            ruleBundles: reconciled.ruleBundles,
          };
        });
      },
      toggleRuleBundle: (bundleId, enabled) => {
        runOnBlueprint((prev) => {
          const bundle = (prev.ruleBundles || []).find((b) => b.id === bundleId);
          const memberIds = new Set(bundle?.ruleGroupIds || []);
          const nextGroups = (prev.ruleGroups || []).map((g) => {
            if (!memberIds.has(g.id)) return g;
            return {
              ...g,
              enabled,
              rules: enabled ? (g.rules || []).map((r) => ({ ...r, enabled: true })) : g.rules,
            };
          });
          const nextBundles = (prev.ruleBundles || []).map((b) =>
            b.id === bundleId ? { ...b, enabled } : b
          );
          const reconciled = reconcileToggleHierarchy(nextGroups, nextBundles);
          return {
            ...prev,
            ruleGroups: reconciled.ruleGroups,
            ruleBundles: reconciled.ruleBundles,
          };
        });
      },
      unlinkRuleGroup: (ruleGroupId) => {
        runOnBlueprint((prev) => {
          const ruleGroups = (prev.ruleGroups || []).filter((g) => g.id !== ruleGroupId);
          const shapeRuleGroups: Record<string, string[]> = {};
          for (const [sid, ids] of Object.entries(prev.shapeRuleGroups || {})) {
            const filtered = (ids || []).filter((id) => id !== ruleGroupId);
            if (filtered.length) shapeRuleGroups[sid] = filtered;
          }
          const ruleBundles = (prev.ruleBundles || []).map((b) => ({
            ...b,
            ruleGroupIds: (b.ruleGroupIds || []).filter((id) => id !== ruleGroupId),
          }));
          return { ...prev, ruleGroups, shapeRuleGroups, ruleBundles };
        });
      },
      updateRule: (ruleGroupId, ruleIndex, patch) => {
        runOnBlueprint((prev) => ({
          ...prev,
          ruleGroups: (prev.ruleGroups || []).map((g) => {
            // Library rules are changed only in the Rule Library.
            if (g.id !== ruleGroupId || g.isGlobal === true) return g;
            const rules = [...(g.rules || [])];
            const cur = rules[ruleIndex];
            if (!cur) return g;
            const fillPatch =
              patch.fill != null ? normalizeNewRuleFillOpacity(patch.fill) : undefined;
            const next: Rule<RuleOutput> = {
              ...cur,
              expression: patch.expression ?? cur.expression,
              output: {
                ...cur.output,
                fill: fillPatch ?? cur.output?.fill,
                text: patch.text ?? cur.output?.text,
              },
            };
            rules[ruleIndex] = next;
            return { ...g, rules };
          }),
        }));
      },
    }),
    [runOnBlueprint, getLiveOrnateExport, service]
  );

  return { buildContextPreamble, actions };
}
