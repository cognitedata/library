import { RuleGroupScopeEditor } from "@/Blueprint/components/RuleGroupScopeEditor/RuleGroupScopeEditor";
import {
  type RuleGroupScopeDraft,
  applyScopeDraftToGroup,
  scopeDraftFromGroup,
  scopeDraftIncompleteReason,
} from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import {
  DEFAULT_RULE_FILL_ALPHA,
  PRESET_COLORS,
  RELATION_RULE_FILL_ALPHA,
} from "@/Blueprint/consts";
import { useIsSuperUser } from "@/Blueprint/hooks/useIsSuperUser";
import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import { useRuleViewKinds } from "@/Blueprint/hooks/useQuery/useRuleViewKinds";
import {
  APP_SETTINGS_VIEW_KEYS,
  type AppSettings,
  type AppSettingsViewKey,
  RULE_DATA_SOURCE_VIEW_KEYS,
  getResourceViewFromAppSettings,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import { explicitSaveInProgressAtom } from "@/Blueprint/state";
import type { PropertyBinding, Rule, RuleGroup, RuleOutput } from "@/Blueprint/typings";
import {
  formatRuleExpressionProperty,
  formatRuleExpressionValue,
} from "@/Blueprint/utils/compileRuleExpression";
import {
  parseComparisonOperandToken,
  parsePropertyComparison,
} from "@/Blueprint/utils/rule-expression-parse";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useAppConfig } from "@/contexts/AppConfigContext";
import { useOptionalNavigation } from "@/contexts/NavigationContext";
import { StyleSelector } from "@/ornate/react/components";
import { SWATCH_COLORS } from "@/ornate/utils/colors";
import { getCogniteAssetView } from "@/utils/cdf/cdm-views";
import { Button, Dropdown, Flex, Input, Menu, Select, Switch, Tooltip } from "@cognite/cogs.js";
import { IconPencil } from "@tabler/icons-react";
import Color from "color";
import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import ColorPicker from "react-best-gradient-color-picker";
import { ReactSortable } from "react-sortablejs";
import { useRecoilValue } from "recoil";
import styled from "styled-components";
import { v4 as uuid } from "uuid";

import {
  type AggregationMatch,
  anyAllBooleanLiteral,
  expandRelationConditionsFromCompoundFilter,
  formatRelationFilterClause,
  mergeRelationFilterConditions,
  parseRelationRuleExpression,
  parseRelationRuleExpressions,
  resolveFilterPropertyOption,
} from "@/Blueprint/utils/relation-rule-parse";
import { formatRuleLabel } from "@/Blueprint/utils/rule-expression-label";
import { isRuleConfigurableRelationCategory } from "@/Blueprint/utils/view-property-category";

import { PropertySelector } from "./PropertySelector";
import { RuleStylePreview } from "./RuleStylePreview";
import {
  OPERATOR_BUTTON_LABELS,
  OPERATOR_SYMBOLS,
  RULE_OPERATORS,
  type RuleOperator,
  SYMBOL_TO_OPERATOR,
} from "./ruleGroupRuleOperators";

type CSSObjectWithLabel = Record<string, unknown>;

export type SelectedShapeForRules = {
  id: string;
  instanceType?: string;
  overlapGroupSize: number;
  linkedResourceCount: number;
  resourceExternalId?: string;
  resourceType?: "asset" | "timeseries" | "file";
};

export type RuleGroupDrawerProps = {
  ruleGroup: RuleGroup;
  onUpdate: (nextRuleGroup: RuleGroup) => void;
  onFinish: () => void;
  /** Canvas selection; a new rule's data source starts from its kind. */
  selectedShape?: SelectedShapeForRules;
  /** When false, global sharing control is disabled (read-only blueprint) */
  hasEditAccess?: boolean;
  /**
   * When provided, the drawer is operating in "global library" mode.
   * The Finish button calls this callback instead of onFinish, passing the final group.
   * The isGlobal toggle is hidden (it's always true in this mode).
   */
  onSaveGlobal?: (group: RuleGroup) => Promise<void> | void;
  /** When true, hides back header and Finish button (used inside RuleGroupModal). */
  embedded?: boolean;
  /** Opens the rule editor for this rule id (e.g. after AI generation). */
  expandRuleId?: string;
};

export type RuleFormProps = {
  existingRule?: Rule<RuleOutput>;
  /** When creating a new rule, pre-fill data source / property from a sibling rule */
  prefillFrom?: Rule<RuleOutput>;
  defaultName?: string;
  /** Canvas selection: a new rule's data source starts from the kind of its one linked resource. */
  selectedShape?: SelectedShapeForRules;
  onDone: (nextRule: Rule<RuleOutput>) => void;
  /** Dismiss the editor without saving. */
  onCancel?: () => void;
  /** Inside RuleGroupModal — adjusts labels and shows save hierarchy hint. */
  embedded?: boolean;
};

function parseExistingSingleRule(
  rule: Rule<RuleOutput>,
  config: AppSettings
): {
  dataSourceKey: string;
  property: string;
  operator: RuleOperator;
  value: string;
  valueMax?: string;
} | null {
  const b = rule.propertyBinding?.[0];
  const expr = rule.expression?.trim() ?? "";
  if (!b || !expr) return null;
  const dataSourceKey = findDataSourceKeyForBinding(b, config);
  const property = b.property === "latest_value" ? "__latest_value__" : b.property;
  const parsed = parsePropertyComparison(expr, b.property);
  if (!parsed) return null;
  return {
    dataSourceKey,
    property,
    operator: parsed.operator,
    value: parsed.value,
    ...(parsed.valueMax != null ? { valueMax: parsed.valueMax } : {}),
  };
}

function findDataSourceKeyForBinding(b: PropertyBinding, config: AppSettings): string {
  const exact = APP_SETTINGS_VIEW_KEYS.find((key) => {
    const v = config[key];
    return (
      v !== undefined && v.space === b.space && v.externalId === b.view && v.version === b.version
    );
  });
  if (exact) return exact;

  const bindView = (b.view ?? "").toLowerCase();
  const byType = APP_SETTINGS_VIEW_KEYS.find((key) => {
    const cfgView = (config[key]?.externalId ?? "").toLowerCase();
    return (
      (cfgView.includes("timeseries") && bindView.includes("timeseries")) ||
      (cfgView.includes("asset") &&
        bindView.includes("asset") &&
        !bindView.includes("timeseries")) ||
      (cfgView.includes("file") && bindView.includes("file"))
    );
  });
  return byType ?? APP_SETTINGS_VIEW_KEYS.find((key) => config[key]) ?? "Asset";
}

type ConditionRowParsed = {
  dataSourceKey: string;
  property: string;
  operator: RuleOperator;
  value: string;
  valueMax?: string;
};

function parsePartExpression(
  part: string,
  binding: PropertyBinding | undefined,
  config: AppSettings
): ConditionRowParsed | null {
  const expr = part.trim();
  if (!expr) return null;
  if (binding) {
    const parsed = parsePropertyComparison(expr, binding.property);
    if (parsed) {
      return {
        dataSourceKey: findDataSourceKeyForBinding(binding, config),
        property: binding.property === "latest_value" ? "__latest_value__" : binding.property,
        operator: parsed.operator,
        value: parsed.value,
        ...(parsed.valueMax != null ? { valueMax: parsed.valueMax } : {}),
      };
    }
  }
  const looseBracket = expr.match(/^\[([^\]]+)\]\s*(===|==|>=|<=|>|<|!=)\s*(.*)$/i);
  if (looseBracket) {
    const prop = looseBracket[1].trim();
    const sym = looseBracket[2] === "===" ? "==" : looseBracket[2];
    const op = SYMBOL_TO_OPERATOR[sym];
    if (!op) return null;
    const value = parseComparisonOperandToken(looseBracket[3] ?? "");
    if (!value) return null;
    return {
      dataSourceKey:
        binding && binding.property === prop
          ? findDataSourceKeyForBinding(binding, config)
          : (APP_SETTINGS_VIEW_KEYS.find((key) => config[key]) ?? "Asset"),
      property: prop === "latest_value" ? "__latest_value__" : prop,
      operator: op,
      value,
    };
  }
  const loose = expr.match(/^(\w+)\s*(===|==|>=|<=|>|<|!=)\s*(.*)$/);
  if (loose) {
    const prop = loose[1];
    const sym = loose[2] === "===" ? "==" : loose[2];
    const op = SYMBOL_TO_OPERATOR[sym];
    if (!op) return null;
    const value = parseComparisonOperandToken(loose[3] ?? "");
    if (!value) return null;
    return {
      dataSourceKey:
        binding && binding.property === prop
          ? findDataSourceKeyForBinding(binding, config)
          : (APP_SETTINGS_VIEW_KEYS.find((key) => config[key]) ?? "Asset"),
      property: prop === "latest_value" ? "__latest_value__" : prop,
      operator: op,
      value,
    };
  }
  return null;
}

function parseExpressionIntoConditions(
  rule: Rule<RuleOutput>,
  config: AppSettings
): { combinator: "and" | "or"; rows: ConditionRowParsed[] } | null {
  const bindings = rule.propertyBinding || [];
  const expr = rule.expression?.trim() ?? "";
  if (!expr) return null;

  let combinator: "and" | "or" = "and";
  let parts: string[];
  if (/\s+and\s+/i.test(expr) && !/\s+or\s+/i.test(expr)) {
    parts = expr
      .split(/\s+and\s+/i)
      .map((p) => p.trim())
      .filter(Boolean);
    combinator = "and";
  } else if (/\s+or\s+/i.test(expr)) {
    parts = expr
      .split(/\s+or\s+/i)
      .map((p) => p.trim())
      .filter(Boolean);
    combinator = "or";
  } else {
    parts = [expr];
  }

  const rows: ConditionRowParsed[] = [];
  for (let i = 0; i < parts.length; i++) {
    const b = bindings[i] ?? bindings[0];
    const row = parsePartExpression(parts[i], b, config);
    if (row) rows.push(row);
    else return null;
  }
  if (rows.length === 0) return null;
  if (combinator === "and" && rows.length === 2) {
    const [a, b] = rows;
    if (a && b && a.dataSourceKey === b.dataSourceKey && a.property === b.property) {
      if (a.operator === "greater than or equal to" && b.operator === "less than or equal to") {
        return {
          combinator: "and",
          rows: [
            {
              ...a,
              operator: "between",
              value: a.value,
              valueMax: b.value,
            },
          ],
        };
      }
      if (a.operator === "less than or equal to" && b.operator === "greater than or equal to") {
        return {
          combinator: "and",
          rows: [
            {
              ...b,
              operator: "between",
              value: b.value,
              valueMax: a.value,
            },
          ],
        };
      }
    }
  }
  return { combinator, rows };
}

const RuleFormWrapper = styled.div`
  padding: 16px;
  background: #fafafa;
  input {
    width: 100%;
  }
  label.field-label {
    display: block;
    padding-top: 8px;
    padding-bottom: 4px;
    font-size: 14px;
    font-weight: 700;

    color: var(--cogs-text-color-secondary);
    text-transform: uppercase;
  }
  .section-label {
    padding-top: 8px;
    padding-bottom: 4px;
    font-size: 14px;
    font-weight: 700;

    color: var(--cogs-text-color-secondary);
    text-transform: uppercase;
  }
`;

const STYLE_DEFAULT = {
  fill: new Color("#22c55e").alpha(DEFAULT_RULE_FILL_ALPHA).string(),
  stroke: new Color("#16a34a").alpha(Math.min(1, DEFAULT_RULE_FILL_ALPHA + 0.2)).string(),
};

const RELATION_STYLE_DEFAULT = {
  fill: new Color("#22c55e").alpha(RELATION_RULE_FILL_ALPHA).string(),
  stroke: new Color("#16a34a").alpha(Math.min(1, RELATION_RULE_FILL_ALPHA + 0.2)).string(),
};

const GRADIENT_DEFAULT =
  "linear-gradient(90deg, RGBA(0,0,0,1) 0%, rgba(9,9,121,1) 35%, rgba(0,212,255,1) 100%)";

const GRADIENT_STYLE_DEFAULT = {
  fill: GRADIENT_DEFAULT,
  colorScale: ["rgba(0,0,0,1)", "rgba(9,9,121,1)", "rgba(0,212,255,1)"],
  colorDomain: [0, 0.35, 1],
};

function getDefaultBinding(): PropertyBinding {
  const assetView = getCogniteAssetView();
  return {
    space: assetView.space,
    view: assetView.externalId,
    version: assetView.version,
    property: "",
    extractor: "NAME",
  };
}

const BindingRow = styled.div`
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
  margin-bottom: 8px;

  & > * {
    min-width: 0;
  }
`;

const BindingActions = styled.div`
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 8px;
  margin-top: 8px;
`;

const BindingSection = styled.div`
  margin-top: 12px;
`;

const BindingLabel = styled.div`
  padding-top: 8px;
  padding-bottom: 4px;
  font-size: 14px;
  font-weight: 700;
  color: var(--cogs-text-color-secondary);
  text-transform: uppercase;
`;

const BindingHelper = styled.div`
  margin-bottom: 8px;
  color: var(--cogs-text-color-secondary);
  font-size: 12px;
`;

const RelationSection = styled.div`
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 12px;
  background-color: #f0f4ff;
  border-radius: 4px;
  border-left: 3px solid #0055cc;
  margin-top: 8px;
`;

const RelationSectionTitle = styled.div`
  font-size: 11px;
  font-weight: 700;
  color: #0055cc;
  text-transform: uppercase;
  letter-spacing: 0.5px;
`;

const RelationFieldLabel = styled.label`
  display: block;
  font-size: 11px;
  color: #555;
  margin-bottom: 3px;
`;

const ConditionAccordion = styled.div`
  display: flex;
  flex-direction: column;
  gap: 8px;
  margin-top: 12px;
`;

const OperatorButtonRow = styled(Flex)`
  flex-wrap: wrap;
  gap: 6px;

  button {
    min-width: 36px;
    white-space: nowrap;
  }
`;

const ConditionCombinatorBar = styled.div`
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 10px;
  background: #f3f4f6;
  border-bottom: 1px solid #e5e7eb;
  font-size: 12px;
  color: var(--cogs-text-color-secondary);
`;

const ConditionCombinatorLabel = styled.span`
  flex-shrink: 0;
  font-weight: 600;
  text-transform: uppercase;
  font-size: 11px;
  letter-spacing: 0.02em;
`;

const RuleStyleSelectorWrap = styled.div`
  width: 100%;
`;

const ConditionAccordionList = styled.div`
  display: flex;
  flex-direction: column;
  gap: 4px;
`;

const ConditionAccordionItem = styled.div<{ $expanded?: boolean }>`
  border: 1px solid ${({ $expanded }) => ($expanded ? "#7dd3fc" : "#e5e7eb")};
  border-radius: 6px;
  background: ${({ $expanded }) => ($expanded ? "#f8fafc" : "#fff")};
  overflow: hidden;
`;

const ConditionSummaryRow = styled.div`
  display: flex;
  align-items: center;
  gap: 6px;
  min-height: 40px;
  padding: 4px 8px;
  cursor: pointer;

  &:hover {
    background: #f3f4f6;
  }
`;

const ConditionExpandedBody = styled.div`
  padding: 0 12px 12px;
  border-top: 1px solid #e5e7eb;
`;

const ConditionExpandedHeader = styled.div`
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 8px 12px;
  border-bottom: 1px solid #e5e7eb;
  background: #f8fafc;
`;

const ConditionExpandedTitle = styled.span`
  flex: 1;
  font-size: 12px;
  font-weight: 600;
  color: #374151;
`;

const ConditionSummaryText = styled.span`
  flex: 1;
  min-width: 0;
  font-size: 12px;
  line-height: 1.3;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
`;

const ConditionDragHandle = styled(Button)`
  flex-shrink: 0;
  cursor: grab;
  padding: 2px;
`;

const ConditionSummaryEditButton = styled(Button)`
  flex-shrink: 0;
  padding: 2px;
`;

const ExpressionPreview = styled.div`
  font-size: 11px;
  color: #888;
  font-family: monospace;
  padding: 4px 6px;
  background: #f5f5f5;
  border-radius: 3px;
  margin-top: 4px;
`;

const AGG_SUFFIX_MAP: Record<string, string> = {
  COUNT: "_count",
  ANY: "_any",
  ALL: "_all",
  NONE: "_none",
  MIN: "_min",
  MAX: "_max",
};

/** Single editor choice — maps to aggregationFn + aggregationMatch without a second dropdown. */
type RelationRuleKind =
  | "COUNT"
  | "ANY_WHERE"
  | "NONE_WHERE"
  | "ALL_WHERE"
  | "NOT_ALL_WHERE"
  | "MIN"
  | "MAX";

const RELATION_RULE_KIND_OPTIONS: Array<{ value: RelationRuleKind; label: string }> = [
  { value: "COUNT", label: "Count — number of related instances" },
  { value: "ANY_WHERE", label: "Any where — at least one matches the filter" },
  { value: "NONE_WHERE", label: "None where — none match (else / if-not branch)" },
  { value: "ALL_WHERE", label: "All where — every instance matches the filter" },
  { value: "NOT_ALL_WHERE", label: "Not all where — at least one does not match (else)" },
  { value: "MIN", label: "Min — minimum property value across related instances" },
  { value: "MAX", label: "Max — maximum property value across related instances" },
];

function relationRuleKindFromRow(row: {
  aggregationFn?: ConditionRow["aggregationFn"];
  aggregationMatch?: AggregationMatch;
}): RelationRuleKind {
  switch (row.aggregationFn) {
    case "ANY":
      return row.aggregationMatch === "inverse" ? "NONE_WHERE" : "ANY_WHERE";
    case "ALL":
      return row.aggregationMatch === "inverse" ? "NOT_ALL_WHERE" : "ALL_WHERE";
    case "NONE":
      return "NONE_WHERE";
    case "MIN":
      return "MIN";
    case "MAX":
      return "MAX";
    default:
      return "COUNT";
  }
}

function rowPatchFromRelationRuleKind(kind: RelationRuleKind): Partial<ConditionRow> {
  switch (kind) {
    case "ANY_WHERE":
      return { aggregationFn: "ANY", aggregationMatch: "positive" };
    case "NONE_WHERE":
      return { aggregationFn: "NONE", aggregationMatch: undefined };
    case "ALL_WHERE":
      return { aggregationFn: "ALL", aggregationMatch: "positive" };
    case "NOT_ALL_WHERE":
      return { aggregationFn: "ALL", aggregationMatch: "inverse" };
    case "MIN":
      return { aggregationFn: "MIN", aggregationMatch: undefined };
    case "MAX":
      return { aggregationFn: "MAX", aggregationMatch: undefined };
    default:
      return { aggregationFn: "COUNT", aggregationMatch: undefined };
  }
}

function anyAllEditorLabel(row: {
  aggregationFn?: ConditionRow["aggregationFn"];
  aggregationMatch?: AggregationMatch;
}): string {
  switch (relationRuleKindFromRow(row)) {
    case "NONE_WHERE":
      return "none where";
    case "NOT_ALL_WHERE":
      return "not all where";
    case "ALL_WHERE":
      return "all where";
    default:
      return "any where";
  }
}

const NotEqualSign = styled.span`
  position: relative;
  display: inline-block;
  font-weight: 600;
  line-height: 1;
  padding: 0 1px;

  &::after {
    content: "";
    position: absolute;
    inset: -1px 0;
    top: 50%;
    height: 2px;
    background: currentColor;
    transform: translateY(-50%) rotate(-45deg);
    pointer-events: none;
  }
`;

function operatorButtonLabel(op: RuleOperator): ReactNode {
  if (op === "equal to") return "=";
  if (op === "not equal to") return <NotEqualSign>=</NotEqualSign>;
  return OPERATOR_BUTTON_LABELS[op];
}

const RELATION_THRESHOLD_OPERATORS: RuleOperator[] = [
  "greater than",
  "greater than or equal to",
  "less than",
  "less than or equal to",
  "equal to",
  "not equal to",
];

type ConditionRowEditorProps = {
  row: ConditionRow;
  rowIndex: number;
  dataSourceOptions: Array<{ value: string; label: string }>;
  isTimeSeriesView: boolean;
  selectedView: { space: string; externalId: string; version: string } | undefined;
  canRemove: boolean;
  onUpdate: (partial: Partial<ConditionRow>) => void;
  onRemove: () => void;
  panelMode?: boolean;
};

const ConditionRowEditor = ({
  row,
  rowIndex,
  dataSourceOptions,
  isTimeSeriesView,
  selectedView,
  canRemove,
  onUpdate,
  onRemove,
  panelMode = false,
}: ConditionRowEditorProps) => {
  const { data: categorizedProps, isLoading: relationPropsLoading } = useRelationPropertiesQuery(
    selectedView?.space ?? "",
    selectedView?.externalId ?? "",
    selectedView?.version ?? ""
  );

  // Fetch scalar properties of the related view for the ANY/ALL filter property selector
  const { data: relatedViewProps } = useRelationPropertiesQuery(
    row.relationView?.space ?? "",
    row.relationView?.externalId ?? "",
    row.relationView?.version ?? ""
  );
  const relatedViewScalarProps = (relatedViewProps ?? [])
    .filter((p) => p.category === "scalar" || p.category === "unknown")
    .map((p) => ({ value: p.identifier, label: p.dmDisplayName ?? p.identifier }));

  const selectedPropMeta = categorizedProps?.find((p) => p.identifier === row.property);
  const isRelationProp = selectedPropMeta
    ? isRuleConfigurableRelationCategory(selectedPropMeta.category)
    : false;

  const isFilterBoolAgg =
    row.aggregationFn === "ANY" || row.aggregationFn === "ALL" || row.aggregationFn === "NONE";
  const filterRequired = isFilterBoolAgg; // filter is mandatory for ANY/ALL/NONE
  const showFilter = true; // show filter section for all aggregation types

  // Auto-pivot when relation property is selected/deselected
  useEffect(() => {
    if (relationPropsLoading) return;
    if (isRelationProp && !row.isRelationMode) {
      const reverseInfo = selectedPropMeta?.reverseInfo;
      onUpdate({
        isRelationMode: true,
        relationView: reverseInfo
          ? {
              space: reverseInfo.space,
              externalId: reverseInfo.externalId,
              version: reverseInfo.version,
            }
          : undefined,
        relationLinkProperty: reverseInfo?.property ?? "",
        aggregationFn: row.aggregationFn ?? "COUNT",
        thresholdOperator: row.thresholdOperator ?? "greater than",
        thresholdValue: row.thresholdValue ?? "0",
      });
    } else if (
      !isRelationProp &&
      row.isRelationMode &&
      !row.relationView &&
      !row.relationLinkProperty
    ) {
      onUpdate({
        isRelationMode: false,
        relationView: undefined,
        relationLinkProperty: undefined,
        aggregationFn: undefined,
        thresholdOperator: undefined,
        thresholdValue: undefined,
        filterProperty: undefined,
        filterOperator: undefined,
        filterValue: undefined,
      });
    }
  }, [
    isRelationProp,
    row.isRelationMode,
    row.relationView,
    row.relationLinkProperty,
    row.aggregationFn,
    row.thresholdOperator,
    row.thresholdValue,
    selectedPropMeta,
    onUpdate,
    relationPropsLoading,
  ]);

  const aggSuffix = row.aggregationFn ? (AGG_SUFFIX_MAP[row.aggregationFn] ?? "") : "";
  const contextKey = row.property ? `${row.property}${aggSuffix}` : "";

  // Expression preview differs for ANY/ALL (shows condition) vs COUNT/MIN/MAX (shows threshold)
  const exprPreview = (() => {
    if (!contextKey) return "";
    const filterSuffix =
      row.filterProperty && row.filterValue
        ? (() => {
            const filterOpSymbol = OPERATOR_SYMBOLS[row.filterOperator ?? "equal to"];
            const numVal = Number(row.filterValue);
            const exprVal =
              Number.isFinite(numVal) && row.filterValue.trim() !== ""
                ? row.filterValue
                : `"${row.filterValue}"`;
            return ` (where: ${row.filterProperty} ${filterOpSymbol} ${exprVal})`;
          })()
        : "";

    if (isFilterBoolAgg) {
      const boolLit =
        row.aggregationFn === "NONE" ? "true" : anyAllBooleanLiteral(row.aggregationMatch);
      return `${contextKey} == ${boolLit}${filterSuffix}`;
    }
    const thresholdOpSymbol = row.thresholdOperator ? OPERATOR_SYMBOLS[row.thresholdOperator] : ">";
    return `${contextKey} ${thresholdOpSymbol} ${row.thresholdValue ?? "0"}${filterSuffix}`;
  })();

  return (
    <div
      style={
        panelMode ? undefined : { marginTop: 16, paddingTop: 12, borderTop: "1px solid #e5e7eb" }
      }
    >
      {!panelMode && <div className="section-label">Condition {rowIndex + 1}</div>}
      <div className="section-label">Data source</div>
      <Select<string>
        aria-label="Data source"
        value={dataSourceOptions.find((o) => o.value === row.dataSourceKey)}
        options={dataSourceOptions}
        onChange={(opt: { value: string; label: string } | null) =>
          opt && onUpdate({ dataSourceKey: opt.value })
        }
      />

      <label className="field-label" htmlFor={`condition-${rowIndex}-property`}>
        Property
      </label>
      <PropertySelector
        space={selectedView?.space ?? ""}
        view={selectedView?.externalId ?? ""}
        version={selectedView?.version ?? ""}
        value={row.property}
        onChange={(v) => onUpdate({ property: v })}
        placeholder=""
        inputId={`condition-${rowIndex}-property`}
        extraOptions={
          isTimeSeriesView ? [{ value: "__latest_value__", label: "Latest value" }] : undefined
        }
      />

      {row.isRelationMode ? (
        <RelationSection>
          <RelationSectionTitle>Relation Rule</RelationSectionTitle>

          <div>
            <RelationFieldLabel htmlFor={`condition-${rowIndex}-relation-kind`}>
              Condition type
            </RelationFieldLabel>
            <Select<RelationRuleKind>
              inputId={`condition-${rowIndex}-relation-kind`}
              value={RELATION_RULE_KIND_OPTIONS.find(
                (o) => o.value === relationRuleKindFromRow(row)
              )}
              options={RELATION_RULE_KIND_OPTIONS}
              onChange={(opt: { value: RelationRuleKind; label: string } | null) => {
                if (!opt) return;
                onUpdate(rowPatchFromRelationRuleKind(opt.value));
              }}
              placeholder="Select when to apply"
              menuPortalTarget={document.body}
              menuPosition="fixed"
              styles={{
                option: (base: CSSObjectWithLabel) => ({
                  ...base,
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                }),
                menuPortal: (base: CSSObjectWithLabel) => ({
                  ...base,
                  zIndex: 9999,
                  minWidth: "300px",
                }),
              }}
            />
          </div>

          {showFilter && (
            <>
              <div>
                <RelationFieldLabel htmlFor={`condition-${rowIndex}-filter-property`}>
                  Filter property (on related view){!filterRequired && " (optional)"}
                </RelationFieldLabel>
                <Select<string>
                  inputId={`condition-${rowIndex}-filter-property`}
                  value={
                    relatedViewScalarProps.find(
                      (o) =>
                        o.value ===
                        resolveFilterPropertyOption(row.filterProperty, relatedViewScalarProps)
                    ) ?? undefined
                  }
                  options={relatedViewScalarProps}
                  onChange={(opt: { value: string; label: string } | null) =>
                    onUpdate({ filterProperty: opt?.value })
                  }
                  placeholder="Select a property to filter on"
                  isLoading={!relatedViewProps && !!row.relationView?.externalId}
                  menuPortalTarget={document.body}
                  menuPosition="fixed"
                  styles={{
                    option: (base: CSSObjectWithLabel) => ({
                      ...base,
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                    }),
                    menuPortal: (base: CSSObjectWithLabel) => ({
                      ...base,
                      zIndex: 9999,
                      minWidth: "300px",
                    }),
                  }}
                />
              </div>

              <div>
                <RelationFieldLabel>
                  Filter operator{!filterRequired && " (optional)"}
                </RelationFieldLabel>
                <OperatorButtonRow>
                  {RELATION_THRESHOLD_OPERATORS.map((op) => (
                    <Button
                      key={op}
                      type={(row.filterOperator ?? "equal to") === op ? "primary" : "secondary"}
                      size="small"
                      title={op}
                      onClick={() => onUpdate({ filterOperator: op })}
                    >
                      {operatorButtonLabel(op)}
                    </Button>
                  ))}
                </OperatorButtonRow>
              </div>

              <div>
                <RelationFieldLabel htmlFor={`condition-${rowIndex}-filter-value`}>
                  Filter value{!filterRequired && " (optional)"}
                </RelationFieldLabel>
                <Input
                  id={`condition-${rowIndex}-filter-value`}
                  value={row.filterValue ?? ""}
                  onChange={(e) => onUpdate({ filterValue: e.target.value })}
                  placeholder="e.g. Overdue (text values will be quoted automatically)"
                />
              </div>
            </>
          )}

          {!isFilterBoolAgg && (
            <>
              <div>
                <RelationFieldLabel>Threshold operator</RelationFieldLabel>
                <OperatorButtonRow>
                  {RELATION_THRESHOLD_OPERATORS.map((op) => (
                    <Button
                      key={op}
                      type={row.thresholdOperator === op ? "primary" : "secondary"}
                      size="small"
                      title={op}
                      onClick={() => onUpdate({ thresholdOperator: op })}
                    >
                      {operatorButtonLabel(op)}
                    </Button>
                  ))}
                </OperatorButtonRow>
              </div>

              <div>
                <RelationFieldLabel htmlFor={`condition-${rowIndex}-threshold-value`}>
                  Threshold value
                </RelationFieldLabel>
                <Input
                  id={`condition-${rowIndex}-threshold-value`}
                  value={row.thresholdValue ?? ""}
                  onChange={(e) => onUpdate({ thresholdValue: e.target.value })}
                  placeholder="e.g. 0"
                />
              </div>
            </>
          )}

          <div>
            <RelationFieldLabel htmlFor={`condition-${rowIndex}-relation-space`}>
              Related view space
            </RelationFieldLabel>
            <Input
              id={`condition-${rowIndex}-relation-space`}
              value={row.relationView?.space ?? ""}
              onChange={(e) =>
                onUpdate({
                  relationView: {
                    space: e.target.value,
                    externalId: row.relationView?.externalId ?? "",
                    version: row.relationView?.version ?? "",
                  },
                })
              }
              placeholder="e.g. sp_enterprise_read"
            />
          </div>

          <div>
            <RelationFieldLabel htmlFor={`condition-${rowIndex}-relation-external-id`}>
              Related view externalId
            </RelationFieldLabel>
            <Input
              id={`condition-${rowIndex}-relation-external-id`}
              value={row.relationView?.externalId ?? ""}
              onChange={(e) =>
                onUpdate({
                  relationView: {
                    space: row.relationView?.space ?? "",
                    externalId: e.target.value,
                    version: row.relationView?.version ?? "",
                  },
                })
              }
              placeholder="e.g. WorkOrder"
            />
          </div>

          <div>
            <RelationFieldLabel htmlFor={`condition-${rowIndex}-relation-version`}>
              Related view version
            </RelationFieldLabel>
            <Input
              id={`condition-${rowIndex}-relation-version`}
              value={row.relationView?.version ?? ""}
              onChange={(e) =>
                onUpdate({
                  relationView: {
                    space: row.relationView?.space ?? "",
                    externalId: row.relationView?.externalId ?? "",
                    version: e.target.value,
                  },
                })
              }
              placeholder="e.g. v1"
            />
          </div>

          <div>
            <RelationFieldLabel htmlFor={`condition-${rowIndex}-relation-link-property`}>
              Link property (on related view)
            </RelationFieldLabel>
            <Input
              id={`condition-${rowIndex}-relation-link-property`}
              value={row.relationLinkProperty ?? ""}
              onChange={(e) => onUpdate({ relationLinkProperty: e.target.value })}
              placeholder="e.g. asset"
            />
          </div>

          {exprPreview && <ExpressionPreview>Expression: {exprPreview}</ExpressionPreview>}
        </RelationSection>
      ) : (
        <>
          <div className="section-label">Operator</div>
          <OperatorButtonRow>
            {RULE_OPERATORS.map((op) => (
              <Button
                key={op}
                type={row.operator === op ? "primary" : "secondary"}
                size="small"
                title={op}
                onClick={() =>
                  onUpdate({
                    operator: op,
                    ...(op !== "between" ? { valueMax: "" } : {}),
                  })
                }
              >
                {operatorButtonLabel(op)}
              </Button>
            ))}
          </OperatorButtonRow>

          {row.operator === "between" ? (
            <>
              <label className="field-label" htmlFor={`condition-${rowIndex}-value-min`}>
                Min (inclusive)
              </label>
              <Input
                id={`condition-${rowIndex}-value-min`}
                value={row.value}
                onChange={(e) => onUpdate({ value: e.target.value })}
                placeholder="e.g. 0"
              />
              <label className="field-label" htmlFor={`condition-${rowIndex}-value-max`}>
                Max (inclusive)
              </label>
              <Input
                id={`condition-${rowIndex}-value-max`}
                value={row.valueMax}
                onChange={(e) => onUpdate({ valueMax: e.target.value })}
                placeholder="e.g. 100"
              />
            </>
          ) : (
            <>
              <label className="field-label" htmlFor={`condition-${rowIndex}-value`}>
                Value
              </label>
              <Input
                id={`condition-${rowIndex}-value`}
                value={row.value}
                onChange={(e) => onUpdate({ value: e.target.value })}
                placeholder="e.g. 50 or open"
              />
            </>
          )}
        </>
      )}

      {canRemove && !panelMode && (
        <Button
          type="ghost-danger"
          size="small"
          icon="Delete"
          style={{ marginTop: 8 }}
          aria-label="Remove condition"
          onClick={onRemove}
        >
          Remove condition
        </Button>
      )}
    </div>
  );
};

const ExtractorOptions: Array<{
  value: PropertyBinding["extractor"];
  label: string;
}> = [
  { value: "NAME", label: "Name" },
  { value: "METADATA", label: "Metadata" },
  { value: "CURRENT_VALUE", label: "Current value" },
  { value: "TIMESTAMP", label: "Timestamp" },
];

const normalizeBindings = (bindings: PropertyBinding[] | undefined) =>
  bindings && bindings.length > 0 ? bindings : [];

const PropertyBindingsEditor = ({
  bindings,
  onChange,
}: {
  bindings?: PropertyBinding[];
  onChange: (next: PropertyBinding[]) => void;
}) => {
  const normalized = normalizeBindings(bindings);

  const updateBinding = (index: number, partial: Partial<PropertyBinding>) => {
    const next = normalized.map((binding, i) =>
      i === index ? { ...binding, ...partial } : binding
    );
    onChange(next);
  };

  const handleRemove = (index: number) => {
    const next = normalized.filter((_, i) => i !== index);
    onChange(next);
  };

  return (
    <BindingSection>
      <BindingLabel>Bindings (optional)</BindingLabel>
      <BindingHelper>
        Bind view properties to rule variables (use property name in expressions).
      </BindingHelper>
      {normalized.map((binding, index) => (
        <div key={`${binding.space}-${binding.view}-${binding.property}-${index}`}>
          <BindingRow>
            <label htmlFor={`binding-${index}-space`} className="sr-only">
              Instance space
            </label>
            <Input
              id={`binding-${index}-space`}
              value={binding.space}
              onChange={(e) => updateBinding(index, { space: e.target.value })}
              placeholder="Instance space (e.g. cdf_cdm)"
            />
            <label htmlFor={`binding-${index}-view`} className="sr-only">
              View externalId
            </label>
            <Input
              id={`binding-${index}-view`}
              value={binding.view}
              onChange={(e) => updateBinding(index, { view: e.target.value })}
              placeholder="View externalId (e.g. CogniteAsset)"
            />
            <label htmlFor={`binding-${index}-version`} className="sr-only">
              View version
            </label>
            <Input
              id={`binding-${index}-version`}
              value={binding.version}
              onChange={(e) => updateBinding(index, { version: e.target.value })}
              placeholder="View version (e.g. v1)"
            />
            <PropertySelector
              space={binding.space}
              view={binding.view}
              version={binding.version}
              value={binding.property}
              onChange={(value) => updateBinding(index, { property: value })}
              placeholder="Property (variable name)"
              inputId={`binding-${index}-property`}
            />
          </BindingRow>
          <BindingRow>
            <Select<PropertyBinding["extractor"]>
              aria-label="Binding extractor"
              value={ExtractorOptions.find((opt) => opt.value === binding.extractor)}
              options={ExtractorOptions}
              onChange={(next: { value: PropertyBinding["extractor"] }) => {
                updateBinding(index, {
                  extractor: next.value,
                  subExtractor: next.value === "METADATA" ? binding.subExtractor : undefined,
                });
              }}
            />
            {binding.extractor === "METADATA" ? (
              <>
                <label htmlFor={`binding-${index}-metadata-key`} className="sr-only">
                  Metadata key
                </label>
                <Input
                  id={`binding-${index}-metadata-key`}
                  value={binding.subExtractor ?? ""}
                  onChange={(e) => updateBinding(index, { subExtractor: e.target.value })}
                  placeholder="Metadata key"
                />
              </>
            ) : (
              <Input value="" disabled placeholder="Metadata key" aria-label="Metadata key" />
            )}
          </BindingRow>
          <BindingActions>
            <Tooltip content="Remove">
              <Button
                size="small"
                type="ghost-danger"
                icon="Delete"
                aria-label="Remove binding"
                onClick={() => handleRemove(index)}
              />
            </Tooltip>
          </BindingActions>
        </div>
      ))}
      <Button
        type="secondary"
        icon="Add"
        onClick={() => onChange([...normalized, { ...getDefaultBinding() }])}
      >
        Add binding
      </Button>
    </BindingSection>
  );
};

type ConditionRow = {
  id: string;
  dataSourceKey: string;
  property: string;
  operator: RuleOperator;
  value: string;
  /** Upper bound for `between` */
  valueMax: string;
  // Relation-mode fields (present when a relation property is selected)
  isRelationMode?: boolean;
  relationView?: { space: string; externalId: string; version: string };
  relationLinkProperty?: string;
  aggregationFn?: "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX";
  thresholdOperator?: RuleOperator;
  thresholdValue?: string;
  /** ANY/ALL: positive (`== true`) vs inverse (`== false`) */
  aggregationMatch?: AggregationMatch;
  // For ANY/ALL: filter condition fields (property + operator + value on the related view)
  filterProperty?: string;
  filterOperator?: RuleOperator;
  filterValue?: string;
};

function formatSummaryValue(val: string): string {
  const numVal = Number(val);
  return Number.isFinite(numVal) && val.trim() !== "" ? val : `"${val}"`;
}

function buildConditionSummary(row: ConditionRow): string {
  const dsLabel = row.dataSourceKey || "—";
  const propLabel =
    row.property === "__latest_value__" ? "latest_value" : row.property.trim() || "(incomplete)";

  if (row.isRelationMode && row.aggregationFn) {
    const aggSuffix = AGG_SUFFIX_MAP[row.aggregationFn] ?? "";
    const contextKey = row.property ? `${row.property}${aggSuffix}` : "(incomplete)";
    const isFilterBoolAgg =
      row.aggregationFn === "ANY" || row.aggregationFn === "ALL" || row.aggregationFn === "NONE";
    if (isFilterBoolAgg) {
      const matchLabel = anyAllEditorLabel(row);
      const filterSuffix =
        row.filterProperty && row.filterValue
          ? ` ${row.filterProperty} ${OPERATOR_SYMBOLS[row.filterOperator ?? "equal to"]} ${formatSummaryValue(row.filterValue)}`
          : "";
      return `${dsLabel} > ${propLabel}: ${matchLabel}${filterSuffix}`;
    }
    const thresholdOpSymbol = row.thresholdOperator ? OPERATOR_SYMBOLS[row.thresholdOperator] : ">";
    return `${dsLabel} > ${contextKey} ${thresholdOpSymbol} ${row.thresholdValue ?? "0"}`;
  }

  if (!row.property.trim()) {
    return `${dsLabel} > (incomplete)`;
  }

  if (row.operator === "between") {
    return `${dsLabel} > ${propLabel} ${row.value || "…"}–${row.valueMax || "…"}`;
  }

  const opSymbol = OPERATOR_SYMBOLS[row.operator];
  const val = row.value.trim() || "…";
  const displayVal = val === "…" ? val : formatSummaryValue(val);
  return `${dsLabel} > ${propLabel} ${opSymbol} ${displayVal}`;
}

/** Sort by persisted `priority` (ascending); missing priority sorts last, stable by original index. */
export function sortRulesByPriority(rules: Rule<RuleOutput>[]): Rule<RuleOutput>[] {
  const indexed = (rules || []).map((r, i) => ({ r, i }));
  indexed.sort((a, b) => {
    const pa = a.r.priority ?? Number.POSITIVE_INFINITY;
    const pb = b.r.priority ?? Number.POSITIVE_INFINITY;
    if (pa !== pb) return pa - pb;
    return a.i - b.i;
  });
  return indexed.map(({ r }) => r);
}

export const RuleForm = ({
  existingRule,
  prefillFrom,
  defaultName,
  selectedShape,
  onDone,
  onCancel,
  embedded = false,
}: RuleFormProps) => {
  const { config } = useAppConfig();
  const explicitSaveInProgress = useRecoilValue(explicitSaveInProgressAtom);
  const firstDataKey = RULE_DATA_SOURCE_VIEW_KEYS.find((key) => config[key]) ?? "Asset";

  const buildInitialRows = useCallback((): { combinator: "and" | "or"; rows: ConditionRow[] } => {
    if (existingRule) {
      const relationParsedMulti = parseRelationRuleExpressions(existingRule, config);
      if (relationParsedMulti) {
        if (relationParsedMulti.conditions.length === 1) {
          const expanded = expandRelationConditionsFromCompoundFilter(
            existingRule,
            relationParsedMulti.conditions[0]
          );
          if (expanded) {
            return {
              combinator: expanded.combinator,
              rows: expanded.conditions.map((c) => ({
                id: uuid(),
                ...c,
                operator: c.thresholdOperator,
                value: c.thresholdValue,
                valueMax: "",
              })),
            };
          }
        }
        return {
          combinator: relationParsedMulti.combinator,
          rows: relationParsedMulti.conditions.map((c) => ({
            id: uuid(),
            ...c,
            operator: c.thresholdOperator,
            value: c.thresholdValue,
            valueMax: "",
          })),
        };
      }
      const relationParsed = parseRelationRuleExpression(existingRule, config);
      if (relationParsed) {
        const expanded = expandRelationConditionsFromCompoundFilter(existingRule, relationParsed);
        return expanded
          ? {
              combinator: expanded.combinator,
              rows: expanded.conditions.map((c) => ({
                id: uuid(),
                ...c,
                operator: c.thresholdOperator,
                value: c.thresholdValue,
                valueMax: "",
              })),
            }
          : {
              combinator: "and" as const,
              rows: [
                {
                  id: uuid(),
                  ...relationParsed,
                  operator: relationParsed.thresholdOperator,
                  value: relationParsed.thresholdValue,
                  valueMax: "",
                },
              ],
            };
      }
      const multi = parseExpressionIntoConditions(existingRule, config);
      if (multi) {
        return {
          combinator: multi.combinator,
          rows: multi.rows.map((r) => ({
            id: uuid(),
            ...r,
            valueMax: r.valueMax ?? "",
          })),
        };
      }
      const single = parseExistingSingleRule(existingRule, config);
      if (single) {
        return {
          combinator: "and",
          rows: [
            {
              id: uuid(),
              ...single,
              valueMax: single.valueMax ?? "",
            },
          ],
        };
      }
    }
    const pre = prefillFrom?.propertyBinding?.[0];
    let ds: string = firstDataKey;
    let prop = "";
    if (pre) {
      ds = findDataSourceKeyForBinding(pre, config);
      prop = pre.property;
    } else {
      // A new group made for the selected shape starts on that shape's kind of data.
      const fromShape = selectedShapeDataSourceKey(selectedShape, config);
      if (fromShape) ds = fromShape;
    }
    return {
      combinator: "and",
      rows: [
        {
          id: uuid(),
          dataSourceKey: ds,
          property: prop,
          operator: "greater than",
          value: "",
          valueMax: "",
        },
      ],
    };
  }, [existingRule, config, prefillFrom, firstDataKey, selectedShape]);

  const [rule, setRule] = useState<Rule<RuleOutput>>(() =>
    existingRule
      ? { ...existingRule }
      : {
          id: uuid(),
          type: "single",
          expression: "",
          output: STYLE_DEFAULT,
          ...(defaultName?.trim() ? { name: defaultName.trim() } : {}),
        }
  );

  const [{ combinator, rows }, setCondState] = useState(buildInitialRows);

  const [expandedConditionId, setExpandedConditionId] = useState<string | null>(() =>
    existingRule ? null : (buildInitialRows().rows[0]?.id ?? null)
  );

  const sortableRows = useMemo(() => rows.map((r) => ({ ...r })), [rows]);

  const expandedRow = rows.find((r) => r.id === expandedConditionId);

  useEffect(() => {
    if (!existingRule?.id) return;
    const initial = buildInitialRows();
    setCondState(initial);
    setExpandedConditionId(null);
  }, [existingRule?.id, buildInitialRows]);

  useEffect(() => {
    if (rows.length === 0) {
      setExpandedConditionId(null);
      return;
    }
    if (expandedConditionId && !rows.some((r) => r.id === expandedConditionId)) {
      setExpandedConditionId(rows[0].id);
    }
  }, [rows, expandedConditionId]);

  const handleChange = (partial: Partial<Rule<RuleOutput>>) =>
    setRule((prev) => ({ ...prev, ...partial }));

  const dataSourceOptions = useMemo(() => {
    const keys: AppSettingsViewKey[] = [...RULE_DATA_SOURCE_VIEW_KEYS];
    if (rows.some((r) => r.dataSourceKey === "File")) {
      keys.push("File");
    }
    return keys.map((key) => ({
      label: key,
      value: key,
    }));
  }, [rows]);

  const updateRow = (id: string, partial: Partial<ConditionRow>) => {
    setCondState((prev) => ({
      ...prev,
      rows: prev.rows.map((r) => (r.id === id ? { ...r, ...partial } : r)),
    }));
  };

  const addRow = () => {
    const newId = uuid();
    const last = rows[rows.length - 1];
    setCondState((prev) => ({
      ...prev,
      rows: [
        ...prev.rows,
        {
          id: newId,
          dataSourceKey: last?.dataSourceKey ?? firstDataKey,
          property: "",
          operator: "greater than",
          value: "",
          valueMax: "",
        },
      ],
    }));
    setExpandedConditionId(newId);
  };

  const removeRow = (id: string) => {
    setCondState((prev) => {
      if (prev.rows.length <= 1) return prev;
      const nextRows = prev.rows.filter((r) => r.id !== id);
      setExpandedConditionId((sel) => (sel === id ? (nextRows[0]?.id ?? null) : sel));
      return { ...prev, rows: nextRows };
    });
  };

  const canApply = rows.every((row) => {
    const v = getResourceViewFromAppSettings(config, row.dataSourceKey);
    if (!v || row.property.trim().length === 0) return false;
    if (row.isRelationMode) {
      if (!row.aggregationFn) return false;
      const isFilterBoolAgg =
        row.aggregationFn === "ANY" || row.aggregationFn === "ALL" || row.aggregationFn === "NONE";
      if (isFilterBoolAgg) {
        // Require a filter condition on the related view property for ANY/ALL
        return (
          (row.filterProperty ?? "").trim().length > 0 && (row.filterValue ?? "").trim().length > 0
        );
      }
      // COUNT/MIN/MAX: threshold required; if filterProperty is set, filterValue must also be set
      const hasThreshold = (row.thresholdValue ?? "").trim().length > 0;
      const hasPartialFilter = (row.filterProperty ?? "").trim().length > 0;
      const hasCompleteFilter = hasPartialFilter && (row.filterValue ?? "").trim().length > 0;
      return hasThreshold && (!hasPartialFilter || hasCompleteFilter);
    }
    if (row.operator === "between") {
      return row.value.trim().length > 0 && row.valueMax.trim().length > 0;
    }
    return row.value.trim().length > 0;
  });

  const apply = () => {
    if (!canApply) return;

    const exprParts: string[] = [];
    const bindingMap = new Map<string, PropertyBinding>();
    const relationExprKeysAdded = new Set<string>();
    const bindingAggFnMap = new Map<string, NonNullable<ConditionRow["aggregationFn"]>>();

    for (const row of rows) {
      const selectedView = resolvedAppView(config, row.dataSourceKey as AppSettingsViewKey);
      if (!selectedView) continue;

      if (row.isRelationMode && row.aggregationFn) {
        const suffix = AGG_SUFFIX_MAP[row.aggregationFn] ?? "_count";
        const contextKey = `${row.property}${suffix}`;
        const isFilterBoolAgg =
          row.aggregationFn === "ANY" ||
          row.aggregationFn === "ALL" ||
          row.aggregationFn === "NONE";
        const isCountMinMax =
          row.aggregationFn === "COUNT" ||
          row.aggregationFn === "MIN" ||
          row.aggregationFn === "MAX";

        const boolLit = anyAllBooleanLiteral(row.aggregationMatch);
        const exprPart = isFilterBoolAgg
          ? `${contextKey} == ${row.aggregationFn === "NONE" ? "true" : boolLit}`
          : `${contextKey} ${OPERATOR_SYMBOLS[row.thresholdOperator ?? "greater than"]} ${row.thresholdValue ?? "0"}`;
        if (!relationExprKeysAdded.has(contextKey)) {
          exprParts.push(exprPart);
          relationExprKeysAdded.add(contextKey);
        }

        // One binding per relation property; merge filter clauses from multiple rows.
        const bindingKey = row.property;
        const existingBinding = bindingMap.get(bindingKey);
        const existingAggFn = bindingAggFnMap.get(bindingKey);
        // ANY/ALL always wins over COUNT (regression lock). Same aggregation merges filters.
        const shouldUpdateBinding =
          !existingBinding ||
          isFilterBoolAgg ||
          (isCountMinMax && existingAggFn === row.aggregationFn);

        if (shouldUpdateBinding) {
          let relationFilterCondition: string | undefined =
            existingBinding?.relationFilterCondition;
          if (row.filterProperty && row.filterValue) {
            const nextClause = formatRelationFilterClause(
              row.filterProperty,
              row.filterOperator ?? "equal to",
              row.filterValue
            );
            relationFilterCondition = mergeRelationFilterConditions(
              relationFilterCondition,
              nextClause,
              combinator
            );
          }

          bindingMap.set(bindingKey, {
            space: selectedView.space,
            view: selectedView.externalId,
            version: selectedView.version,
            property: row.property,
            extractor: "NAME",
            relationType: "reverse_direct",
            ...(row.relationView ? { relationView: row.relationView } : {}),
            ...(row.relationLinkProperty ? { relationLinkProperty: row.relationLinkProperty } : {}),
            ...(relationFilterCondition ? { relationFilterCondition } : {}),
          });
          bindingAggFnMap.set(bindingKey, row.aggregationFn);
        }
        continue;
      }

      const isLatestValue = row.property === "__latest_value__";
      const bindingProperty = isLatestValue ? "latest_value" : row.property;
      const expressionProp = formatRuleExpressionProperty(bindingProperty);
      const isTimeSeriesView = selectedView.externalId?.includes("TimeSeries") ?? false;
      if (row.operator === "between") {
        const low = formatRuleExpressionValue(row.value.trim());
        const high = formatRuleExpressionValue(row.valueMax.trim());
        // Use Filtrex `and` (not JS `&&`) — Filtrex does not recognise &&.
        exprParts.push(`${expressionProp} >= ${low} and ${expressionProp} <= ${high}`);
      } else {
        const symbol = OPERATOR_SYMBOLS[row.operator];
        exprParts.push(
          `${expressionProp} ${symbol} ${formatRuleExpressionValue(row.value.trim())}`
        );
      }
      if (!bindingMap.has(bindingProperty)) {
        bindingMap.set(bindingProperty, {
          space: selectedView.space,
          view: selectedView.externalId,
          version: selectedView.version,
          property: bindingProperty,
          extractor: isLatestValue || isTimeSeriesView ? "CURRENT_VALUE" : "NAME",
        });
      }
    }
    const propertyBinding = [...bindingMap.values()];
    if (exprParts.length === 0) return;
    const expression = exprParts.join(` ${combinator} `);

    const nextRule: Rule<RuleOutput> = {
      ...rule,
      id: rule.id,
      type: "single",
      expression,
      output: rule.output,
      propertyBinding,
      // New rules: explicitly enabled so post-save refetch doesn't default to false (applyDefaultEnableToBlueprint ?? false fallback).
      // Edited rules: preserve existing enabled state.
      enabled: existingRule ? rule.enabled : true,
      ...(typeof rule.name === "string" && rule.name.trim() ? { name: rule.name.trim() } : {}),
    };

    onDone(nextRule);
  };

  const expandedViewForEditor = expandedRow
    ? resolvedAppView(config, expandedRow.dataSourceKey as AppSettingsViewKey)
    : undefined;
  const isTimeSeriesViewForEditor =
    expandedViewForEditor?.externalId?.includes("TimeSeries") ?? false;

  const mergedRuleStyle = useMemo(() => {
    const defaults = rows.some((r) => r.isRelationMode) ? RELATION_STYLE_DEFAULT : STYLE_DEFAULT;
    return {
      fill: rule.output.fill ?? defaults.fill,
      stroke: rule.output.stroke ?? defaults.stroke,
    };
  }, [rows, rule.output]);

  const renderCombinatorBar = () => (
    <ConditionCombinatorBar>
      <ConditionCombinatorLabel>Combine with previous</ConditionCombinatorLabel>
      <Flex gap={6}>
        <Button
          type={combinator === "and" ? "primary" : "secondary"}
          size="small"
          onClick={(e) => {
            e.stopPropagation();
            setCondState((p) => ({ ...p, combinator: "and" }));
          }}
        >
          AND
        </Button>
        <Button
          type={combinator === "or" ? "primary" : "secondary"}
          size="small"
          onClick={(e) => {
            e.stopPropagation();
            setCondState((p) => ({ ...p, combinator: "or" }));
          }}
        >
          OR
        </Button>
      </Flex>
    </ConditionCombinatorBar>
  );

  const saveRuleLabel = embedded ? (existingRule ? "Update rule" : "Create rule") : "Apply";

  return (
    <RuleFormWrapper>
      <label className="field-label" htmlFor="rule-title-input">
        Rule title
      </label>
      <Input
        id="rule-title-input"
        value={rule.name ?? ""}
        onChange={(e) =>
          handleChange({
            name: e.target.value,
          })
        }
        placeholder="e.g. High temperature warning"
      />

      <ConditionAccordion>
        <ConditionAccordionList>
          <ReactSortable
            list={sortableRows}
            setList={(newList) => setCondState((prev) => ({ ...prev, rows: newList }))}
            handle=".condition-drag-handle"
            animation={150}
          >
            {sortableRows.map((row, rowIndex) => {
              const isExpanded = row.id === expandedConditionId;
              const summary = buildConditionSummary(row);
              return (
                <ConditionAccordionItem key={row.id} $expanded={isExpanded}>
                  {rowIndex > 0 ? renderCombinatorBar() : null}
                  {isExpanded ? (
                    <>
                      <ConditionExpandedHeader>
                        <ConditionDragHandle
                          type="ghost"
                          size="small"
                          icon="List"
                          aria-label="Reorder condition"
                          className="condition-drag-handle"
                        />
                        <ConditionExpandedTitle>Condition {rowIndex + 1}</ConditionExpandedTitle>
                        <Button
                          type="secondary"
                          size="small"
                          onClick={() => setExpandedConditionId(null)}
                        >
                          Collapse
                        </Button>
                      </ConditionExpandedHeader>
                      <ConditionExpandedBody>
                        <ConditionRowEditor
                          row={row}
                          rowIndex={rowIndex}
                          dataSourceOptions={dataSourceOptions}
                          isTimeSeriesView={isTimeSeriesViewForEditor}
                          selectedView={expandedViewForEditor}
                          canRemove={rows.length > 1}
                          panelMode
                          onUpdate={(partial) => updateRow(row.id, partial)}
                          onRemove={() => removeRow(row.id)}
                        />
                      </ConditionExpandedBody>
                    </>
                  ) : (
                    <ConditionSummaryRow onClick={() => setExpandedConditionId(row.id)}>
                      <ConditionDragHandle
                        type="ghost"
                        size="small"
                        icon="List"
                        aria-label="Reorder condition"
                        className="condition-drag-handle"
                        onClick={(e) => e.stopPropagation()}
                      />
                      <ConditionSummaryText title={summary}>{summary}</ConditionSummaryText>
                      <ConditionSummaryEditButton
                        type="ghost"
                        size="small"
                        aria-label="Edit condition"
                        onClick={(e) => {
                          e.stopPropagation();
                          setExpandedConditionId(row.id);
                        }}
                      >
                        <IconPencil size={14} />
                      </ConditionSummaryEditButton>
                      {rows.length > 1 && (
                        <Tooltip content="Remove">
                          <Button
                            type="ghost-danger"
                            size="small"
                            icon="Delete"
                            aria-label="Remove condition"
                            onClick={(e) => {
                              e.stopPropagation();
                              removeRow(row.id);
                            }}
                          />
                        </Tooltip>
                      )}
                    </ConditionSummaryRow>
                  )}
                </ConditionAccordionItem>
              );
            })}
          </ReactSortable>
        </ConditionAccordionList>

        <Button type="secondary" icon="Add" block onClick={addRow}>
          Add condition
        </Button>
      </ConditionAccordion>

      <div className="section-label">then</div>
      <RuleStyleSelectorWrap>
        <StyleSelector
          layout="row"
          style={mergedRuleStyle}
          onChange={(nextStyle) =>
            handleChange({
              output: {
                ...rule.output,
                fill: nextStyle.fill ?? mergedRuleStyle.fill,
                stroke: nextStyle.stroke ?? mergedRuleStyle.stroke,
              },
            })
          }
        />
      </RuleStyleSelectorWrap>

      {onCancel ? (
        <Flex gap={8} style={{ marginTop: 8, flexWrap: "wrap" }}>
          <Button type="secondary" onClick={onCancel}>
            {embedded ? "Discard changes" : "Cancel"}
          </Button>
          <DisabledReasonTooltip
            reason={explicitSaveInProgress && canApply && "Saving…"}
            className="flex min-w-[120px] flex-1"
          >
            <Button
              type="primary"
              style={{ flex: 1, minWidth: 120 }}
              disabled={!canApply || explicitSaveInProgress}
              onClick={apply}
            >
              {saveRuleLabel}
            </Button>
          </DisabledReasonTooltip>
        </Flex>
      ) : (
        <DisabledReasonTooltip
          reason={explicitSaveInProgress && canApply && "Saving…"}
          className="mt-2 flex w-full"
        >
          <Button
            type="primary"
            block
            disabled={!canApply || explicitSaveInProgress}
            onClick={apply}
          >
            {saveRuleLabel}
          </Button>
        </DisabledReasonTooltip>
      )}
    </RuleFormWrapper>
  );
};

export const GradientRuleForm = ({ existingRule, onDone, onCancel }: RuleFormProps) => {
  const explicitSaveInProgress = useRecoilValue(explicitSaveInProgressAtom);
  const [rule, setRule] = useState<Rule<RuleOutput>>(() =>
    existingRule
      ? {
          ...existingRule,
        }
      : {
          id: uuid(),
          type: "gradient",
          expression: "",
          gradient: GRADIENT_DEFAULT,
          output: GRADIENT_STYLE_DEFAULT,
        }
  );

  const [attribute, setAttribute] = useState(rule.expression.split(" <= ")[1]);
  const [min, setMin] = useState(rule.expression.split(" <= ")[0]);
  const [max, setMax] = useState(rule.expression.split(" <= ")[2]);
  const [color, setColor] = useState(rule.gradient);

  // Simplified gradient parsing since useColorPicker is not exported
  const getNewColorAndDomain = () => {
    // Fallback to simple color array if gradient parsing fails
    const colors = ["#ffffff", "#000000"];
    const domainRange = [0, 1];
    return { colors, domainRange };
  };

  const handleChange = (partial: Partial<Rule<RuleOutput>>) =>
    setRule((prev) => ({ ...prev, ...partial }));

  const onFinish = () => {
    const { colors, domainRange } = getNewColorAndDomain();

    const finalRule: Rule<RuleOutput> = {
      ...rule,
      gradient: rule.gradient,
      output: {
        ...rule.output,
        fill: rule.output.fill,
        colorScale: colors,
        colorDomain: domainRange,
      },
    };
    onDone(finalRule);
  };

  const handleColorPickerChange = (nextColor: string) => {
    const { colors, domainRange } = getNewColorAndDomain();
    setColor(nextColor);
    handleChange({
      gradient: nextColor,
      output: {
        ...rule.output,
        fill: nextColor,
        colorScale: colors,
        colorDomain: domainRange,
      },
    });
  };

  return (
    <RuleFormWrapper>
      <label className="field-label" htmlFor="gradient-rule-attribute">
        Attribute
      </label>
      <Input
        id="gradient-rule-attribute"
        value={attribute}
        onChange={(e) => {
          setAttribute(e.target.value);
          handleChange({ expression: `${min} <= ${e.target.value} <= ${max}` });
        }}
        placeholder="e.g. corrosion"
      />
      <label className="field-label" htmlFor="gradient-rule-min">
        Min
      </label>
      <Input
        id="gradient-rule-min"
        value={min}
        onChange={(e) => {
          setMin(e.target.value);
          handleChange({
            expression: `${e.target.value} <= ${attribute} <= ${max}`,
            output: {
              ...rule.output,
              gradientMin: Number.parseInt(e.target.value, 10),
            },
          });
        }}
      />
      <label className="field-label" htmlFor="gradient-rule-max">
        Max
      </label>
      <Input
        id="gradient-rule-max"
        value={max}
        onChange={(e) => {
          setMax(e.target.value);
          handleChange({
            expression: `${min} <= ${attribute} <= ${e.target.value}`,
            output: {
              ...rule.output,
              gradientMax: Number.parseInt(e.target.value, 10),
            },
          });
        }}
      />
      <div className="section-label">Gradient Set</div>
      <ColorPicker
        value={color}
        onChange={handleColorPickerChange}
        hideColorTypeBtns
        hideInputType
        hideAdvancedSliders
        hideColorGuide
        height={100}
        presets={SWATCH_COLORS.map<string>((c) => c.rgb().toString())}
      />
      <PropertyBindingsEditor
        bindings={rule.propertyBinding}
        onChange={(nextBindings) => handleChange({ propertyBinding: nextBindings })}
      />
      {onCancel ? (
        <Flex gap={8} style={{ marginTop: 8, flexWrap: "wrap" }}>
          <Button type="secondary" onClick={onCancel}>
            Cancel
          </Button>
          <DisabledReasonTooltip
            reason={explicitSaveInProgress && "Saving…"}
            className="flex min-w-[120px] flex-1"
          >
            <Button
              type="primary"
              style={{ flex: 1, minWidth: 120 }}
              disabled={explicitSaveInProgress}
              onClick={onFinish}
            >
              Apply
            </Button>
          </DisabledReasonTooltip>
        </Flex>
      ) : (
        <DisabledReasonTooltip
          reason={explicitSaveInProgress && "Saving…"}
          className="mt-2 flex w-full"
        >
          <Button type="primary" block disabled={explicitSaveInProgress} onClick={onFinish}>
            Apply
          </Button>
        </DisabledReasonTooltip>
      )}
    </RuleFormWrapper>
  );
};

type RuleDisplayProps = {
  rule: Rule<RuleOutput>;
  selectedShape?: SelectedShapeForRules;
  onUpdate: (nextRule: Rule<RuleOutput>) => void;
  onDelete: () => void;
  onDuplicate?: (rule: Rule<RuleOutput>) => void;
  /** When this matches `rule.id`, the editor opens (e.g. after duplicate). */
  expandRuleId?: string;
  onEditClosed?: () => void;
  embedded?: boolean;
  /** Why this rule cannot be changed here (a library group's rule); its controls are disabled. */
  readOnlyReason?: string;
};

/** A library group's rules are written only through the Rule Library. */
export const LIBRARY_RULE_READ_ONLY_REASON = "Edit in the Rule Library";

const RuleDisplayWrapper = styled.div`
  display: block;
  background: #fafafa;
  border-radius: 6px;
  padding: 12px 16px;
  margin-top: 0;
  min-width: 0;
`;

const SortableRuleRow = styled.div`
  display: flex;
  align-items: flex-start;
  gap: 4px;
  margin-top: 8px;
  min-width: 0;

  &:first-child {
    margin-top: 0;
  }
`;

const SortableRuleRowMain = styled.div`
  flex: 1;
  min-width: 0;
`;

const DragRuleHandle = styled(Button)`
  flex-shrink: 0;
  margin-top: 4px;
  cursor: grab;
`;

const RuleExpressionReadout = styled.div`
  font-size: 12px;
  font-weight: 400;
  color: #6b7280;
  line-height: 1.45;
  overflow-wrap: anywhere;
  word-break: break-word;
  min-width: 0;
`;

export const RuleDisplay = ({
  rule,
  selectedShape,
  onUpdate,
  onDelete,
  onDuplicate,
  expandRuleId,
  onEditClosed,
  embedded = false,
  readOnlyReason,
}: RuleDisplayProps) => {
  const [ruleType, setRuleType] = useState("");

  useEffect(() => {
    if (expandRuleId === rule.id) {
      setRuleType(rule.type ? rule.type : "single");
    }
  }, [expandRuleId, rule.id, rule.type]);

  if (ruleType === "single") {
    return (
      <RuleForm
        existingRule={rule}
        selectedShape={selectedShape}
        embedded={embedded}
        onCancel={() => {
          setRuleType("");
          onEditClosed?.();
        }}
        onDone={(next) => {
          onUpdate(next);
          setRuleType("");
          onEditClosed?.();
        }}
      />
    );
  }
  if (ruleType === "gradient") {
    return (
      <GradientRuleForm
        existingRule={rule}
        onCancel={() => {
          setRuleType("");
          onEditClosed?.();
        }}
        onDone={(next) => {
          onUpdate(next);
          setRuleType("");
          onEditClosed?.();
        }}
      />
    );
  }

  return (
    <RuleDisplayWrapper>
      <div style={{ flex: 1, minWidth: 0 }}>
        {/* Row 1: colour swatch + editable name + action buttons */}
        <div style={{ display: "flex", alignItems: "center", gap: 6, marginBottom: 6 }}>
          <RuleStylePreview rule={rule} />
          <div style={{ flex: 1, minWidth: 0 }}>
            <EditableInput
              value={rule.name ?? ""}
              onValueChange={(nextName) => onUpdate({ ...rule, name: nextName })}
              pencilAriaLabel="Edit rule name"
              readOnly={Boolean(readOnlyReason)}
            />
          </div>
          <Flex gap={4} style={{ flexShrink: 0 }}>
            {onDuplicate && (
              <DisabledReasonTooltip reason={readOnlyReason}>
                <Tooltip content="Duplicate">
                  <Button
                    type="ghost"
                    size="small"
                    icon="Copy"
                    aria-label="Duplicate rule"
                    disabled={Boolean(readOnlyReason)}
                    onClick={() => onDuplicate(rule)}
                  />
                </Tooltip>
              </DisabledReasonTooltip>
            )}
            <DisabledReasonTooltip reason={readOnlyReason}>
              <Tooltip content="Edit">
                <Button
                  type="ghost"
                  size="small"
                  icon="Edit"
                  aria-label="Edit rule"
                  disabled={Boolean(readOnlyReason)}
                  onClick={() => {
                    setRuleType(rule.type ? rule.type : "single");
                  }}
                />
              </Tooltip>
            </DisabledReasonTooltip>
            <DisabledReasonTooltip reason={readOnlyReason}>
              <Tooltip content="Delete">
                <Button
                  type="ghost"
                  size="small"
                  icon="Delete"
                  aria-label="Delete rule"
                  disabled={Boolean(readOnlyReason)}
                  onClick={() => onDelete()}
                />
              </Tooltip>
            </DisabledReasonTooltip>
          </Flex>
        </div>
        {/* Row 2: expression label — full width, no cramping */}
        <RuleExpressionReadout title={rule.expression}>
          {formatRuleLabel(rule.expression, rule.propertyBinding)}
        </RuleExpressionReadout>
      </div>
    </RuleDisplayWrapper>
  );
};

const EditableInputWrapper = styled.div`
  display: inline-flex;
  align-items: center;
  gap: 4px;
  max-width: 100%;
  width: max-content;
  min-width: 0;
  vertical-align: top;

  input {
    flex: 0 1 auto;
    min-width: 3ch;
    max-width: 100%;
    background: transparent;
    border: none;
    border-bottom: 1px solid transparent;
    border-radius: 0;
    padding: 2px 0;
    font-size: 16px;
    font-weight: 600;
    line-height: 1.3;
    box-sizing: content-box;
    cursor: text;
    outline: none;
    transition: border-color 0.15s;
    field-sizing: content;

    &:hover {
      border-bottom-color: #d1d5db;
    }

    &:focus {
      border-bottom-color: #6366f1;
    }
  }
`;

const EditablePencilButton = styled.button`
  display: inline-flex;
  flex-shrink: 0;
  align-items: center;
  justify-content: center;
  padding: 2px;
  border: none;
  background: transparent;
  color: #9ca3af;
  cursor: pointer;
  border-radius: 4px;

  &:hover {
    color: #6b7280;
    background: #f3f4f6;
  }
`;

export const EditableInput = ({
  value,
  onValueChange,
  pencilAriaLabel = "Edit name",
  readOnly = false,
}: {
  value: string;
  onValueChange: (nextValue: string) => void;
  pencilAriaLabel?: string;
  /** Shown as plain text: no edits, no pencil. */
  readOnly?: boolean;
}) => {
  const [inputValue, setInputValue] = useState(value);
  const inputRef = useRef<HTMLInputElement>(null);

  // Sync local state when prop changes externally
  useEffect(() => {
    setInputValue(value);
  }, [value]);

  const focusInput = () => {
    inputRef.current?.focus();
    inputRef.current?.select();
  };

  const inputWidthCh = Math.max(inputValue.length, value.length, 4);

  return (
    <EditableInputWrapper>
      <input
        ref={inputRef}
        value={inputValue}
        readOnly={readOnly}
        style={{ width: `${inputWidthCh}ch` }}
        onChange={(e) => setInputValue(e.target.value)}
        onBlur={() => {
          if (inputValue !== value) {
            onValueChange(inputValue);
          }
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter") {
            onValueChange((e.target as HTMLInputElement).value);
            (e.target as HTMLInputElement).blur();
          } else if (e.key === "Escape") {
            setInputValue(value);
            (e.target as HTMLInputElement).blur();
          }
        }}
      />
      {!readOnly && (
        <EditablePencilButton
          type="button"
          tabIndex={-1}
          aria-label={pencilAriaLabel}
          onClick={focusInput}
        >
          <IconPencil size={14} stroke={1.75} aria-hidden />
        </EditablePencilButton>
      )}
    </EditableInputWrapper>
  );
};

const RuleGroupWrapper = styled.div<{ $embedded?: boolean }>`
  display: flex;
  flex-direction: column;
  align-items: ${({ $embedded }) => ($embedded ? "stretch" : "center")};
  padding: ${({ $embedded }) => ($embedded ? "0" : "0 12px 16px")};
  gap: 12px;
  width: 100%;
  min-width: 0;
  box-sizing: border-box;

  > * {
    width: 100%;
    max-width: ${({ $embedded }) => ($embedded ? "none" : "560px")};
  }

  h3 {
    margin-bottom: 0;
  }
`;

const RuleGroupHeader = styled.div`
  padding: 0;
  text-align: left;
  width: 100%;
  min-width: 0;
  box-sizing: border-box;
`;

const RuleGroupActions = styled(Flex)<{ $embedded?: boolean }>`
  justify-content: ${({ $embedded }) => ($embedded ? "flex-start" : "center")};
  gap: 12px;
  margin: ${({ $embedded }) => ($embedded ? "0" : "16px 0")};
  width: 100%;
  align-items: center;
`;

const EmbeddedRulesSection = styled.div`
  border: 1px solid #e5e7eb;
  border-radius: 8px;
  padding: 12px;
  background: #f9fafb;
`;

const EmbeddedRulesHeader = styled.div`
  font-size: 13px;
  font-weight: 600;
  color: var(--cogs-text-color-primary, #111827);
  margin-bottom: 8px;
`;

const EmbeddedRulesHint = styled.div`
  margin: 0 0 12px;
  font-size: 12px;
  line-height: 1.45;
  color: var(--cogs-text-color-secondary, #6b7280);

  p {
    margin: 0;
  }

  p + p {
    margin-top: 6px;
  }

  strong {
    font-weight: 600;
    color: var(--cogs-text-color-primary, #374151);
  }
`;

/**
 * "Applies to" for a library group in the Rule Library (superusers only). There is no canvas, so
 * it lists and searches resources only. A "Specific" choice with nothing picked yet stays local:
 * written as tags it would mean "All".
 */
function LibraryRuleGroupScope({
  ruleGroup,
  onUpdate,
}: {
  ruleGroup: RuleGroup;
  onUpdate: (nextRuleGroup: RuleGroup) => void;
}) {
  const [draft, setDraft] = useState<RuleGroupScopeDraft>(() => scopeDraftFromGroup(ruleGroup));
  const ruleGroups = useMemo(() => [ruleGroup], [ruleGroup]);
  const kinds = useRuleViewKinds(ruleGroups);
  return (
    <div className="mt-6">
      <RuleGroupScopeEditor
        group={ruleGroup}
        draft={draft}
        kinds={kinds}
        onChange={(next) => {
          setDraft(next);
          if (!scopeDraftIncompleteReason(next)) onUpdate(applyScopeDraftToGroup(ruleGroup, next));
        }}
      />
    </div>
  );
}

/** The rule data source of the selected shape's one linked resource, when it has exactly one. */
function selectedShapeDataSourceKey(
  selectedShape: SelectedShapeForRules | undefined,
  config: AppSettings
): string | undefined {
  if (!selectedShape?.instanceType) return undefined;
  if (selectedShape.linkedResourceCount !== 1 || selectedShape.overlapGroupSize > 1) {
    return undefined;
  }
  const key = selectedShape.instanceType;
  if (!RULE_DATA_SOURCE_VIEW_KEYS.includes(key as (typeof RULE_DATA_SOURCE_VIEW_KEYS)[number])) {
    return undefined;
  }
  return getResourceViewFromAppSettings(config, key) ? key : undefined;
}

export const RuleGroupDrawer = ({
  ruleGroup,
  onUpdate,
  onFinish,
  selectedShape,
  hasEditAccess = true,
  onSaveGlobal,
  embedded = false,
  expandRuleId: expandRuleIdProp,
}: RuleGroupDrawerProps) => {
  const [ruleType, setRuleType] = useState(String);
  const [expandRuleId, setExpandRuleId] = useState<string | undefined>();
  const [saving, setSaving] = useState(false);
  const isSuperUser = useIsSuperUser();
  const isGlobalMode = Boolean(onSaveGlobal);
  const isEditable = isGlobalMode || ruleGroup.isGlobal !== true;
  const navigation = useOptionalNavigation();

  useEffect(() => {
    if (expandRuleIdProp) setExpandRuleId(expandRuleIdProp);
  }, [expandRuleIdProp]);
  // Shallow clones: react-sortablejs mutates list items (chosen/selected); blueprint rules may be sealed.
  const sortedRules = useMemo(
    () => sortRulesByPriority(ruleGroup.rules || []).map((r) => ({ ...r })),
    [ruleGroup.rules]
  );

  const ruleListContent = sortedRules.map((rule) => (
    <SortableRuleRow key={rule.id}>
      {isEditable && (
        <DragRuleHandle
          type="ghost"
          size="small"
          icon="List"
          aria-label="Reorder rule"
          className="rule-drag-handle"
        />
      )}
      <SortableRuleRowMain>
        <RuleDisplay
          rule={rule}
          selectedShape={selectedShape}
          embedded={embedded}
          readOnlyReason={isEditable ? undefined : LIBRARY_RULE_READ_ONLY_REASON}
          expandRuleId={expandRuleId}
          onEditClosed={() => setExpandRuleId(undefined)}
          onDuplicate={(r) => {
            const nextColor = PRESET_COLORS[ruleGroup.rules.length % PRESET_COLORS.length];
            const fill = nextColor.hex();
            const strokeColor =
              typeof (nextColor as { darken?: (n: number) => { hex: () => string } }).darken ===
              "function"
                ? (nextColor as { darken: (n: number) => { hex: () => string } }).darken(0.15).hex()
                : fill;
            const newRule: Rule<RuleOutput> = {
              ...r,
              id: uuid(),
              name: r.name?.trim() ? `${r.name.trim()} (copy)` : undefined,
              expression: r.expression,
              output: {
                ...r.output,
                fill,
                stroke: strokeColor,
              },
              propertyBinding: r.propertyBinding
                ? r.propertyBinding.map((b) => ({ ...b }))
                : undefined,
            };
            const nextRules = [...ruleGroup.rules, newRule].map((ruleItem, idx) => ({
              ...ruleItem,
              priority: idx,
            }));
            onUpdate({
              ...ruleGroup,
              rules: nextRules,
            });
            setExpandRuleId(newRule.id);
          }}
          onUpdate={(nextRule) => {
            onUpdate({
              ...ruleGroup,
              rules: ruleGroup.rules.map((r) => (r.id === nextRule.id ? nextRule : r)),
            });
          }}
          onDelete={() => {
            const remaining = ruleGroup.rules.filter((r) => r.id !== rule.id);
            onUpdate({
              ...ruleGroup,
              rules: remaining.map((ruleItem, idx) => ({ ...ruleItem, priority: idx })),
            });
          }}
        />
      </SortableRuleRowMain>
    </SortableRuleRow>
  ));

  const addRuleActions =
    ruleType === "" ? (
      <RuleGroupActions $embedded={embedded}>
        {embedded ? (
          <Flex alignItems="center" gap={8} style={{ flexWrap: "wrap" }}>
            <DisabledReasonTooltip reason={!isEditable && "View only"}>
              <Button
                icon="Add"
                iconPlacement="left"
                type="secondary"
                size="small"
                disabled={!isEditable}
                onClick={() => setRuleType("single")}
              >
                Add expression
              </Button>
            </DisabledReasonTooltip>
            <DisabledReasonTooltip reason={!isEditable && "View only"}>
              <Button
                icon="Add"
                iconPlacement="left"
                type="secondary"
                size="small"
                disabled={!isEditable}
                onClick={() => setRuleType("gradient")}
              >
                Add gradient
              </Button>
            </DisabledReasonTooltip>
          </Flex>
        ) : (
          <Dropdown
            content={
              <Menu>
                <Menu.Item key="single" onClick={() => setRuleType("single")}>
                  Expression
                </Menu.Item>
                <Menu.Item key="gradient" onClick={() => setRuleType("gradient")}>
                  Gradient
                </Menu.Item>
              </Menu>
            }
          >
            <DisabledReasonTooltip reason={!isEditable && "View only"}>
              <Button icon="Add" iconPlacement="left" type="secondary" disabled={!isEditable}>
                Add rule
              </Button>
            </DisabledReasonTooltip>
          </Dropdown>
        )}
        {!embedded && (
          <Button
            type="primary"
            loading={saving}
            onClick={async () => {
              if (onSaveGlobal) {
                setSaving(true);
                try {
                  await onSaveGlobal({ ...ruleGroup, isGlobal: true });
                } finally {
                  setSaving(false);
                }
              } else {
                onFinish();
              }
            }}
          >
            {onSaveGlobal ? "Save to Library" : "Finish"}
          </Button>
        )}
      </RuleGroupActions>
    ) : null;

  const rulesBody = (
    <>
      {!isEditable && navigation && (
        <Flex alignItems="center" gap={8} style={{ flexWrap: "wrap" }}>
          <span style={{ fontSize: 12, color: "#6b7280" }}>
            This is a library group. Its rules are changed in the Rule Library.
          </span>
          <Button
            type="ghost"
            size="small"
            icon="ExternalLink"
            onClick={() => navigation.navigate("ruleLibrary")}
          >
            Open Rule Library
          </Button>
        </Flex>
      )}
      {sortedRules.length > 0 &&
        (isEditable ? (
          <ReactSortable
            list={sortedRules}
            setList={(newList) => {
              const byId = new Map(ruleGroup.rules.map((r) => [r.id, r]));
              const merged = newList.map((item, idx) => {
                const full = byId.get(item.id);
                return { ...(full ?? item), priority: idx };
              });
              onUpdate({ ...ruleGroup, rules: merged });
            }}
            animation={150}
            handle=".rule-drag-handle"
          >
            {ruleListContent}
          </ReactSortable>
        ) : (
          ruleListContent
        ))}
      {addRuleActions}
      {ruleType === "single" && (
        <RuleForm
          selectedShape={selectedShape}
          embedded={embedded}
          prefillFrom={
            (ruleGroup.rules || []).length > 0
              ? ruleGroup.rules[ruleGroup.rules.length - 1]
              : undefined
          }
          defaultName={`Rule ${(ruleGroup.rules || []).length + 1}`}
          onDone={(nextRule) => {
            const prev = ruleGroup.rules || [];
            onUpdate({
              ...ruleGroup,
              rules: [...prev, { ...nextRule, priority: prev.length }],
            });
            setRuleType("");
          }}
        />
      )}
      {ruleType === "gradient" && (
        <GradientRuleForm
          defaultName={`Rule ${(ruleGroup.rules || []).length + 1}`}
          onDone={(nextRule) => {
            const prev = ruleGroup.rules || [];
            onUpdate({
              ...ruleGroup,
              rules: [...prev, { ...nextRule, priority: prev.length }],
            });
            setRuleType("");
          }}
        />
      )}
    </>
  );

  return (
    <RuleGroupWrapper $embedded={embedded}>
      {!embedded && (
        <Flex
          alignItems="center"
          gap={8}
          style={{ width: "100%", minWidth: 0, marginBottom: 4, paddingTop: 8 }}
        >
          <Tooltip content="Back">
            <Button
              type="ghost"
              size="small"
              icon="ArrowLeft"
              aria-label="Back to rules"
              onClick={onFinish}
              style={{ flexShrink: 0 }}
            />
          </Tooltip>
          <RuleGroupHeader style={{ flex: 1, minWidth: 0, marginBottom: 0 }}>
            <EditableInput
              value={ruleGroup.name}
              onValueChange={(nextName) => {
                onUpdate({ ...ruleGroup, name: nextName });
              }}
              pencilAriaLabel="Edit rule group name"
            />
          </RuleGroupHeader>
        </Flex>
      )}
      {isSuperUser && !isGlobalMode && !embedded && (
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
              name="rule-group-is-global"
              size="small"
              checked={ruleGroup.isGlobal === true}
              disabled={!hasEditAccess}
              onChange={(on) => onUpdate({ ...ruleGroup, isGlobal: on })}
            />
          </DisabledReasonTooltip>
        </Flex>
      )}
      {embedded ? (
        <EmbeddedRulesSection>
          <EmbeddedRulesHeader>Rules</EmbeddedRulesHeader>
          {sortedRules.length === 0 && ruleType === "" ? (
            <EmbeddedRulesHint>
              <p>
                <strong>Expression</strong> — apply fill colors when property or relation conditions
                match.
              </p>
              <p>
                <strong>Gradient</strong> — map a numeric property to a continuous color scale
                between min and max.
              </p>
            </EmbeddedRulesHint>
          ) : null}
          {rulesBody}
        </EmbeddedRulesSection>
      ) : (
        rulesBody
      )}
      {isGlobalMode && isSuperUser && (
        <LibraryRuleGroupScope ruleGroup={ruleGroup} onUpdate={onUpdate} />
      )}
    </RuleGroupWrapper>
  );
};
