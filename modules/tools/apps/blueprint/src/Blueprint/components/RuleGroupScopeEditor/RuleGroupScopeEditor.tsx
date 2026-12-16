import { ResourceAutoComplete } from "@/Blueprint/ResourceAutoComplete";
import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import type { ViewKinds } from "@/Blueprint/utils/rule-targeting";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { Button, Tooltip } from "@cognite/cogs.js";
import type { Asset, Timeseries } from "@cognite/sdk";
import { useId, useMemo } from "react";

import {
  LIBRARY_SCOPE_REASON,
  type RuleGroupScopeDraft,
  SPECIFIC_SCOPE_EMPTY_REASON,
  type ScopeKind,
  type ScopeResource,
  addResourceToScopeDraft,
  addShapesToScopeDraft,
  allScopeLabel,
  isInBulkApplyBundle,
  scopeKindsOfGroup,
  shapesInScopeDraft,
} from "./scope-draft";
import type { ScopeCanvas } from "./useScopeCanvas";

export const SCOPE_SPACE_HINT =
  "A specific scope matches each asset or time series by its external ID, in any space.";
export const BULK_APPLY_SCOPE_REASON = "Bulk-apply bundle: applies to all";
// Longer explanations, shown as helper text under the control rather than in a tooltip.
const BULK_APPLY_SCOPE_HELP =
  "In a bulk-apply bundle a group applies to every shape its rules run on.";
const LIBRARY_SCOPE_HELP =
  "Library rule groups are shared by every blueprint. Change where this one applies in the Rule Library.";
const SPECIFIC_SCOPE_EMPTY_HELP =
  "Add an asset or time series, or choose All: a group with no resources applies to all.";
export const NO_SELECTION_REASON = "Select shapes on the canvas first";

const KIND_LABELS: Record<ScopeKind, { section: string; search: string; none: string }> = {
  asset: {
    section: "Assets",
    search: "Search assets to add",
    none: "No asset chosen: the group's asset rules apply to none.",
  },
  timeseries: {
    section: "Time series",
    search: "Search time series to add",
    none: "No time series chosen: the group's time series rules apply to none.",
  },
};

export type RuleGroupScopeEditorProps = {
  /** The group being edited: its id and rules (kinds, count). Its tags are not read. */
  group: RuleGroup;
  draft: RuleGroupScopeDraft;
  onChange: (draft: RuleGroupScopeDraft) => void;
  /** Kinds of the views the rules bind to; undefined while they load. */
  kinds: ViewKinds;
  /** The blueprint's canvas; absent in the Rule Library, which has none. */
  canvas?: ScopeCanvas;
  /** The blueprint's bundles: a group in a bulk-apply bundle applies to all. */
  ruleBundles?: RuleBundle[];
  /** Set when the scope can't be changed here, and why. */
  readOnlyReason?: string;
  /** Called after "Show on blueprint" selected the shapes. */
  onShowOnBlueprint?: () => void;
};

function ResourceChip({
  resource,
  onRemove,
}: {
  resource: ScopeResource;
  onRemove?: () => void;
}) {
  const label = resource.name && resource.name !== resource.externalId ? resource.name : undefined;
  return (
    <li
      className="flex max-w-full min-w-0 items-center gap-1 rounded bg-gray-100 py-1 pr-1 pl-2 text-xs"
      data-scope-resource={resource.externalId}
    >
      <span className="flex min-w-0 flex-col">
        {label ? (
          <span className="truncate font-medium text-gray-900" title={label}>
            {label}
          </span>
        ) : null}
        <span className="truncate text-gray-500" title={resource.externalId}>
          {resource.externalId}
        </span>
      </span>
      {onRemove ? (
        <Tooltip content="Remove">
          <Button
            type="ghost"
            size="small"
            icon="Close"
            aria-label={`Remove ${label ?? resource.externalId}`}
            onClick={onRemove}
          />
        </Tooltip>
      ) : null}
    </li>
  );
}

function ChipList({
  resources,
  onRemove,
}: {
  resources: ScopeResource[];
  onRemove?: (externalId: string) => void;
}) {
  if (resources.length === 0) return null;
  return (
    <ul className="m-0 flex list-none flex-wrap gap-1.5 p-0">
      {resources.map((resource) => (
        <ResourceChip
          key={resource.externalId}
          resource={resource}
          onRemove={onRemove ? () => onRemove(resource.externalId) : undefined}
        />
      ))}
    </ul>
  );
}

/**
 * "Applies to": the one place a rule group's scope is chosen. Scope is the group's tags, one list
 * for the whole group: "All" (no tags) or "Specific" resources. A group whose rules run on assets
 * and time series lists the chosen resources per kind, but the All/Specific choice is shared,
 * because a single list cannot say "all assets, but only these time series".
 */
export function RuleGroupScopeEditor({
  group,
  draft,
  onChange,
  kinds,
  canvas,
  ruleBundles,
  readOnlyReason,
  onShowOnBlueprint,
}: RuleGroupScopeEditorProps) {
  const baseId = useId();
  const inBulk = isInBulkApplyBundle({ ruleBundles }, group.id);
  const lockedReason = inBulk ? BULK_APPLY_SCOPE_REASON : readOnlyReason;
  const readOnly = Boolean(lockedReason);
  const lockedHelp = inBulk
    ? BULK_APPLY_SCOPE_HELP
    : readOnlyReason === LIBRARY_SCOPE_REASON
      ? LIBRARY_SCOPE_HELP
      : undefined;
  const mode = inBulk ? "all" : draft.mode;
  const groupKinds = useMemo(() => scopeKindsOfGroup(group, kinds), [group, kinds]);
  const hasRules = (group.rules ?? []).length > 0;

  const byKind = useMemo(() => {
    const map = new Map<ScopeKind | "other", ScopeResource[]>();
    for (const resource of draft.resources) {
      const kind = resource.kind ?? (groupKinds.length === 1 ? groupKinds[0] : "other");
      map.set(kind, [...(map.get(kind) ?? []), resource]);
    }
    return map;
  }, [draft.resources, groupKinds]);

  const inScope = useMemo(
    () =>
      canvas
        ? shapesInScopeDraft(
            group,
            inBulk ? { ...draft, mode: "all" } : draft,
            canvas.shapes,
            { ruleBundles },
            kinds
          )
        : [],
    [canvas, group, draft, inBulk, ruleBundles, kinds]
  );
  const countPending = hasRules && kinds === undefined;

  const removeResource = (externalId: string) =>
    onChange({ ...draft, resources: draft.resources.filter((r) => r.externalId !== externalId) });

  const pick = (kind: ScopeKind) => (next: Asset | Timeseries) => {
    if (!next.externalId) return;
    onChange(
      addResourceToScopeDraft(draft, {
        externalId: next.externalId,
        kind,
        name: next.name || undefined,
      })
    );
  };

  const selection = canvas?.selection ?? [];
  const addSelectedReason = selection.length === 0 ? NO_SELECTION_REASON : undefined;
  const unlinkedCount = draft.unlinkedShapeKeys.length;

  return (
    <section
      aria-labelledby={`${baseId}-heading`}
      className="flex flex-col gap-2 rounded-lg border border-gray-200 p-3"
      data-testid="rule-group-scope-editor"
    >
      <h3
        id={`${baseId}-heading`}
        className="m-0 text-xs font-semibold tracking-wide text-gray-500 uppercase"
      >
        Applies to
      </h3>
      {lockedReason ? <p className="m-0 text-xs text-gray-500">{lockedReason}</p> : null}
      {lockedHelp ? (
        <p className="m-0 text-xs text-gray-500" data-testid="scope-help">
          {lockedHelp}
        </p>
      ) : null}
      <div role="radiogroup" aria-label="Applies to" className="flex flex-wrap gap-4 text-sm">
        <label className="inline-flex items-center gap-1.5">
          <input
            type="radio"
            name={`${baseId}-mode`}
            checked={mode === "all"}
            disabled={readOnly}
            onChange={() => onChange({ ...draft, mode: "all" })}
          />
          {allScopeLabel(groupKinds)}
        </label>
        <label className="inline-flex items-center gap-1.5">
          <input
            type="radio"
            name={`${baseId}-mode`}
            checked={mode === "specific"}
            disabled={readOnly}
            // Coming from "All", the shapes "All" gave the group are not carried over.
            onChange={() => onChange({ ...draft, mode: "specific", unlinkedShapeKeys: [] })}
          />
          Specific
        </label>
      </div>

      {mode === "specific" ? (
        <div className="flex flex-col gap-3">
          {draft.resources.length === 0 && !readOnly ? (
            <>
              <p className="m-0 text-xs text-amber-700">{SPECIFIC_SCOPE_EMPTY_REASON}</p>
              <p className="m-0 text-xs text-gray-500">{SPECIFIC_SCOPE_EMPTY_HELP}</p>
            </>
          ) : null}
          {groupKinds.map((kind) => {
            const resources = byKind.get(kind) ?? [];
            const inputId = `${baseId}-${kind}-search`;
            return (
              <div key={kind} className="flex flex-col gap-1.5" data-scope-kind={kind}>
                <span className="text-xs font-medium text-gray-700">
                  {KIND_LABELS[kind].section}
                </span>
                <ChipList resources={resources} onRemove={readOnly ? undefined : removeResource} />
                {resources.length === 0 && hasRules && groupKinds.length > 1 ? (
                  <p className="m-0 text-xs text-amber-700">{KIND_LABELS[kind].none}</p>
                ) : null}
                {readOnly ? null : (
                  <>
                    <label htmlFor={inputId} className="sr-only">
                      {KIND_LABELS[kind].search}
                    </label>
                    <ResourceAutoComplete
                      inputId={inputId}
                      resourceType={kind === "asset" ? "ASSET" : "TIMESERIES"}
                      usage={canvas?.usage(kind)}
                      placeholder={KIND_LABELS[kind].search}
                      setSelectedResource={pick(kind)}
                    />
                  </>
                )}
              </div>
            );
          })}
          {(byKind.get("other") ?? []).length > 0 ? (
            <div className="flex flex-col gap-1.5" data-scope-kind="other">
              <span className="text-xs font-medium text-gray-700">Not on this blueprint</span>
              <ChipList
                resources={byKind.get("other") ?? []}
                onRemove={readOnly ? undefined : removeResource}
              />
            </div>
          ) : null}
          {unlinkedCount > 0 ? (
            <div className="flex flex-wrap items-center gap-1.5 text-xs text-gray-700">
              <span className="rounded bg-gray-100 px-2 py-1">
                {unlinkedCount === 1 ? "1 unlinked shape" : `${unlinkedCount} unlinked shapes`}
              </span>
              {readOnly ? null : (
                <Button
                  type="ghost"
                  size="small"
                  aria-label="Remove unlinked shapes"
                  onClick={() => onChange({ ...draft, unlinkedShapeKeys: [] })}
                >
                  Remove
                </Button>
              )}
            </div>
          ) : null}
          {canvas && !readOnly ? (
            <div>
              <DisabledReasonTooltip reason={addSelectedReason}>
                <Button
                  type="secondary"
                  size="small"
                  icon="Add"
                  iconPlacement="left"
                  disabled={Boolean(addSelectedReason)}
                  onClick={() => onChange(addShapesToScopeDraft(draft, selection))}
                >
                  {selection.length > 1
                    ? `Add selected on canvas (${selection.length})`
                    : "Add selected on canvas"}
                </Button>
              </DisabledReasonTooltip>
            </div>
          ) : null}
        </div>
      ) : null}

      {canvas ? (
        <div className="flex flex-wrap items-center gap-2 text-xs text-gray-700">
          <span data-testid="scope-shape-count">
            {countPending
              ? "Counting shapes…"
              : `Applies to ${inScope.length} ${inScope.length === 1 ? "shape" : "shapes"} on this blueprint`}
          </span>
          {!countPending && inScope.length > 0 ? (
            <Button
              type="link"
              size="small"
              onClick={() => {
                canvas.showShapes(inScope);
                onShowOnBlueprint?.();
              }}
            >
              Show on blueprint
            </Button>
          ) : null}
        </div>
      ) : null}
      <p className="m-0 text-xs text-gray-500">{SCOPE_SPACE_HINT}</p>
    </section>
  );
}

const SUMMARY_TOOLTIP_MAX_NAMES = 20;

const KIND_NOUNS: Record<ScopeKind | "other", [string, string]> = {
  asset: ["asset", "assets"],
  timeseries: ["time series", "time series"],
  other: ["resource", "resources"],
};

/** "3 assets", "2 time series", "3 assets · 2 time series"; one resource names itself. */
function scopeSummaryText(
  resources: ReadonlyArray<{ kind: ScopeKind | "other"; label: string }>
): string {
  if (resources.length === 1) {
    const only = resources[0];
    return `1 ${KIND_NOUNS[only.kind][0]}: ${only.label}`;
  }
  const counts = new Map<ScopeKind | "other", number>();
  for (const { kind } of resources) counts.set(kind, (counts.get(kind) ?? 0) + 1);
  return (["asset", "timeseries", "other"] as const)
    .filter((kind) => counts.has(kind))
    .map((kind) => {
      const n = counts.get(kind) ?? 0;
      return `${n} ${KIND_NOUNS[kind][n === 1 ? 0 : 1]}`;
    })
    .join(" · ");
}

/** The scope line of a group that has no rules yet. */
export const NO_RULES_YET_LABEL = "No rules yet";

/**
 * The saved scope of a group, as the Rules list shows it: one muted line, "All time series" or a
 * count per kind ("3 assets · 2 time series"). Hovering lists the names. The full chip list lives
 * in the editor only. `names` gives the names the canvas knows for externalIds.
 */
export function RuleGroupScopeSummary({
  group,
  kinds,
  inBulkApplyBundle,
  names,
}: {
  group: Pick<RuleGroup, "tags" | "rules">;
  kinds: ViewKinds;
  inBulkApplyBundle?: boolean;
  names?: ReadonlyMap<string, string | undefined>;
}) {
  const tags = (group.tags ?? []).map((tag) => tag.trim()).filter(Boolean);
  const groupKinds = scopeKindsOfGroup(group, kinds);
  const lineClass = "m-0 truncate text-xs text-gray-500";
  // A group without rules colours nothing, whatever its scope says ("All assets and time series"
  // would read as if it did).
  if (Array.isArray(group.rules) && group.rules.length === 0) {
    return (
      <p className={lineClass} data-testid="rule-group-scope-summary">
        {NO_RULES_YET_LABEL}
      </p>
    );
  }
  if (inBulkApplyBundle || tags.length === 0) {
    return (
      <p className={lineClass} data-testid="rule-group-scope-summary">
        {allScopeLabel(groupKinds)}
      </p>
    );
  }
  const sorted = [...new Set(tags)].sort();
  // A tag carries no kind of its own: it is known only when the group's rules run on one kind.
  const kind: ScopeKind | "other" = groupKinds.length === 1 ? groupKinds[0] : "other";
  const resources = sorted.map((externalId) => {
    const name = names?.get(externalId);
    return { kind, externalId, label: name || externalId };
  });
  const shown = resources.slice(0, SUMMARY_TOOLTIP_MAX_NAMES);
  const hidden = resources.length - shown.length;
  return (
    <Tooltip
      content={
        <span className="flex flex-col">
          {shown.map((r) => (
            <span key={r.externalId}>{r.label}</span>
          ))}
          {hidden > 0 ? <span>{`+${hidden} more`}</span> : null}
        </span>
      }
      position="bottom"
    >
      <p className={`${lineClass}`} data-testid="rule-group-scope-summary">
        {scopeSummaryText(resources)}
      </p>
    </Tooltip>
  );
}
