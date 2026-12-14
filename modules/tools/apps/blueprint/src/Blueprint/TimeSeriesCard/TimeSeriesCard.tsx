import { Button, Icon, Tooltip } from "@cognite/cogs.js";
import { useCallback, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { RefObject } from "react";

import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";

import { useTimeSeriesLatestReadings } from "@/Blueprint/hooks/useQuery/timeSeriesLatestCache";
import {
  type CogniteTimeSeriesInstance,
  type TrendPeriod,
  getTrendTimeDomain,
  useTimeSeriesDetailQuery,
  useTimeSeriesTrendQuery,
} from "@/Blueprint/hooks/useQuery/useAssetCardQuery";
import type { PinnedTimeSeriesCard } from "@/Blueprint/state";
import { resolveRuleGraphBlueprint } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import {
  extractSparklineBand,
  extractSparklineBands,
  resolveSparklineThresholdLines,
  selectTsFiredRuleOutputsForDisplay,
} from "@/Blueprint/utils/rule-thresholds";
import { SparklineChart } from "@/Blueprint/utils/sparkline-chart";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import { readingUnitLabel } from "@/utils/cdf/unit-label";
import { repairMisdecodedUtf8 } from "@/utils/text/repair-utf8";
import { formatReading, formatTimestamp } from "@/utils/timeseries";

import { CardDragGrip } from "@/Blueprint/AssetCard/CardDragGrip";
import { MetaLabel, MetaRow, MetaValue, MetadataBlock } from "@/Blueprint/AssetCard/elements";
import { type StageRect, computeLeaderLinePoints } from "@/Blueprint/AssetCard/positionCard";
import {
  CardFieldPicker,
  type CardHeaderActionsProp,
  CardHeaderActionsSlot,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import {
  AppliedRulesRecommendationsSection,
  hasVisibleRuleDetail,
} from "@/Blueprint/components/RecommendationBlock/RecommendationBlock";
import { CardTagDisplaySection } from "@/Blueprint/components/TagDisplaySection/TagDisplaySection";
import { CARD_NATIVE_SELECT_PROPS } from "@/Blueprint/components/cardNativeSelect";
import { useTimeSeriesCardFieldStorageKey } from "@/Blueprint/hooks/useBuiltInCardFields";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import {
  DEFAULT_TIMESERIES_CARD_FIELDS,
  resolvedAppView,
} from "@/Blueprint/service/app-settings.service";
import {
  EMPTY_CARD_FIELD_VALUE,
  formatCardFieldValue,
  labelForCardFieldKey,
} from "@/Blueprint/utils/card-field-display";
import {
  CARD_SECTION_KEYS,
  TIMESERIES_CARD_BUILT_IN_FIELDS,
  TIMESERIES_CARD_SECTION_FIELDS,
  buildCardFieldGroups,
  isBuiltInCardFieldKey,
} from "@/Blueprint/utils/card-field-groups";
import {
  TIMESERIES_CARD_DESCRIPTION_VISIBLE_CHOICE,
  unionCardFieldKeys,
} from "@/Blueprint/utils/card-field-storage";
import { isListableCardPropertyCategory } from "@/Blueprint/utils/view-property-category";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { CogniteOrnate } from "@/ornate/ornate";
import {
  CardContent,
  CardHeader,
  CardHeaderBottomRow,
  CardHeaderClose,
  CardHeaderTopRow,
  CardTitle,
  DescriptionBlock,
  LastUpdated,
  PeriodRow,
  SectionTitle,
  SparklinePanel,
  TimeSeriesCardWrapper,
  TimeSeriesConnectorOverlay,
} from "./elements";

type TimeSeriesCardProps = {
  card: PinnedTimeSeriesCard;
  /** The blueprint's viewer, to reach the card's chip (Customize's "Show unit" for the tag). */
  ornateViewerRef?: RefObject<CogniteOrnate | undefined>;
  blueprint?: BlueprintDefinition;
  ruleOutputs?: RuleOutput[];
  onClose: () => void;
  onPositionChange?: (position: { x: number; y: number }) => void;
  /** Link, comment, and delete controls shown before the close button. */
  headerActions?: CardHeaderActionsProp;
  /** Stage-space client rect of the linked shape, for computing the nearest edge for the leader line. */
  shapeRect?: StageRect | null;
  /** Canvas viewport dimensions for clamping the card and connector line. */
  stageBounds?: { width: number; height: number } | null;
  /** True when the linked shape is user-hidden or not visible. */
  isShapeHidden?: boolean;
  /** Maximum card height capped to canvas container. */
  maxHeight?: number;
  /** Callback fired when measured size of the card changes. */
  onCardSizeChange?: (size: { width: number; height: number }) => void;
};

const PERIOD_OPTIONS: { id: TrendPeriod; label: string }[] = [
  { id: "1m", label: "1 month" },
  { id: "3m", label: "3 months" },
  { id: "6m", label: "6 months" },
  { id: "1y", label: "1 year" },
  { id: "3y", label: "3 years" },
];

const PERIOD_EMPTY_COPY: Record<TrendPeriod, string> = {
  "1m": "No datapoints in the last month",
  "3m": "No datapoints in the last 3 months",
  "6m": "No datapoints in the last 6 months",
  "1y": "No datapoints in the last year",
  "3y": "No datapoints in the last 3 years",
};

const DESCRIPTION_CHOICE_KEYS = [TIMESERIES_CARD_DESCRIPTION_VISIBLE_CHOICE];

/**
 * Display text of a property row. Unit rows read like the current reading (catalog symbol, else
 * the source unit text); the raw value only shows when no unit resolves.
 */
const formatMetadataRow = (
  key: string,
  value: unknown,
  resolvedUnit: string
): string | undefined => {
  if (key === "unit" && resolvedUnit) return resolvedUnit;
  const formatted = formatCardFieldValue(value);
  return key === "unit" || key === "sourceUnit"
    ? formatted && repairMisdecodedUtf8(formatted)
    : formatted;
};

export const TimeSeriesCard = ({
  card,
  ornateViewerRef,
  blueprint,
  ruleOutputs,
  onClose,
  onPositionChange,
  headerActions,
  shapeRect,
  stageBounds,
  isShapeHidden,
  maxHeight,
  onCardSizeChange,
}: TimeSeriesCardProps) => {
  const ruleGraphBlueprint = resolveRuleGraphBlueprint(blueprint);
  const { config } = useAppConfig();
  const timeSeriesView = resolvedAppView(config, "Time Series");
  const fieldStorageKey = useTimeSeriesCardFieldStorageKey();
  const viewPropsQuery = useRelationPropertiesQuery(
    timeSeriesView?.space ?? "",
    timeSeriesView?.externalId ?? "",
    timeSeriesView?.version ?? ""
  );

  const [trendPeriod, setTrendPeriod] = useState<TrendPeriod>("1y");
  const wrapperRef = useRef<HTMLDivElement>(null);
  const [cardSize, setCardSize] = useState({ w: 380, h: 420 });

  const onCardSizeChangeRef = useRef(onCardSizeChange);
  onCardSizeChangeRef.current = onCardSizeChange;

  useLayoutEffect(() => {
    const el = wrapperRef.current;
    if (!el) return undefined;
    let lastW = 0;
    let lastH = 0;
    const measure = () => {
      const w = el.offsetWidth || 380;
      const h = el.offsetHeight || 420;
      if (w !== lastW || h !== lastH) {
        lastW = w;
        lastH = h;
        setCardSize({ w, h });
        onCardSizeChangeRef.current?.({ width: w, height: h });
      }
    };
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const dragRef = useRef<{
    pointerId: number;
    startClientX: number;
    startClientY: number;
    startX: number;
    startY: number;
  } | null>(null);

  const onHeaderPointerDown = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      if (!onPositionChange || e.button !== 0) return;
      if (
        (e.target as HTMLElement).closest(
          "button, [role='button'], input, label, [data-card-title], .cogs-dropdown"
        )
      )
        return;
      e.currentTarget.setPointerCapture(e.pointerId);
      dragRef.current = {
        pointerId: e.pointerId,
        startClientX: e.clientX,
        startClientY: e.clientY,
        startX: card.position.x,
        startY: card.position.y,
      };
    },
    [onPositionChange, card.position.x, card.position.y]
  );

  const onHeaderPointerMove = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      const d = dragRef.current;
      if (!d || !onPositionChange || e.pointerId !== d.pointerId) return;
      const dx = e.clientX - d.startClientX;
      const dy = e.clientY - d.startClientY;
      onPositionChange({
        x: d.startX + dx,
        y: d.startY + dy,
      });
    },
    [onPositionChange]
  );

  const onHeaderPointerEnd = useCallback((e: React.PointerEvent<HTMLElement>) => {
    const d = dragRef.current;
    if (!d || e.pointerId !== d.pointerId) return;
    try {
      e.currentTarget.releasePointerCapture(e.pointerId);
    } catch {
      // already released
    }
    dragRef.current = null;
  }, []);

  const detailQuery = useTimeSeriesDetailQuery(
    card.timeSeriesExternalId,
    card.timeSeriesSpace,
    true
  );
  const instance = detailQuery.data;
  const instanceRecord = instance as Record<string, unknown> | null | undefined;

  // Reverse relations and edges hold no value on the instance; direct relations (unit) do.
  const unlistedPropertyKeys = useMemo(
    () =>
      new Set(
        (viewPropsQuery.data ?? [])
          .filter((p) => !isListableCardPropertyCategory(p.category))
          .map((p) => p.identifier)
      ),
    [viewPropsQuery.data]
  );

  const viewPropertyIdentifiers = useMemo(
    () =>
      (viewPropsQuery.data ?? [])
        .filter((p) => isListableCardPropertyCategory(p.category))
        .map((p) => p.identifier),
    [viewPropsQuery.data]
  );
  const fieldLabelByKey = useMemo(() => {
    const map = new Map<string, string>();
    for (const opt of viewPropsQuery.data ?? []) {
      if (opt.dmDisplayName) map.set(opt.identifier, opt.dmDisplayName);
    }
    return map;
  }, [viewPropsQuery.data]);

  const availableFieldKeys = useMemo(
    () => unionCardFieldKeys(viewPropertyIdentifiers, instanceRecord, [], unlistedPropertyKeys),
    [viewPropertyIdentifiers, instanceRecord, unlistedPropertyKeys]
  );

  const { visibleFields, toggleField, isToggleBlocked, showPicker, setShowPicker } =
    useCardFieldPreferences({
      storageKey: fieldStorageKey,
      defaultFields: DEFAULT_TIMESERIES_CARD_FIELDS,
      availableKeys: availableFieldKeys,
      availableLoaded: !viewPropsQuery.isLoading && !detailQuery.isLoading,
      builtInFields: TIMESERIES_CARD_BUILT_IN_FIELDS,
      legacyListOptionalKeys: DESCRIPTION_CHOICE_KEYS,
    });
  const showPickerRef = useRef(showPicker);
  showPickerRef.current = showPicker;
  const toggleFieldPicker = useCallback(
    () => setShowPicker(!showPickerRef.current),
    [setShowPicker]
  );

  const isString =
    instance != null &&
    ((instance as Record<string, unknown>).isString === true ||
      (instance as Record<string, unknown>).type === "string");

  const sectionFieldsForPicker = useMemo(
    () =>
      isString
        ? TIMESERIES_CARD_SECTION_FIELDS.filter((field) => field.key !== CARD_SECTION_KEYS.trend)
        : TIMESERIES_CARD_SECTION_FIELDS,
    [isString]
  );
  const fieldGroups = useMemo(
    () =>
      buildCardFieldGroups(
        availableFieldKeys,
        (key) => labelForCardFieldKey(key, fieldLabelByKey.get(key)),
        sectionFieldsForPicker
      ),
    [availableFieldKeys, fieldLabelByKey, sectionFieldsForPicker]
  );
  const showLatestValue = visibleFields.includes(CARD_SECTION_KEYS.latestValue);
  const showTrend = visibleFields.includes(CARD_SECTION_KEYS.trend);
  const showAppliedRules = visibleFields.includes(CARD_SECTION_KEYS.appliedRules);
  const showRuleDetails = hasVisibleRuleDetail(visibleFields);
  // A visible description with text shows as its own block instead of a property row.
  const showDescriptionBlock =
    Boolean(instance?.description) &&
    visibleFields.includes(TIMESERIES_CARD_DESCRIPTION_VISIBLE_CHOICE);

  // The same series, space and cache entry as the chip on the blueprint and the rule evaluation.
  const tsView = useMemo(() => resolvedAppView(config, "Time Series"), [config]);
  const seriesRef = useMemo(
    () => ({
      externalId: card.timeSeriesExternalId,
      space: card.timeSeriesSpace?.trim() || tsView.space,
    }),
    [card.timeSeriesExternalId, card.timeSeriesSpace, tsView.space]
  );
  const seriesRefs = useMemo(() => [seriesRef], [seriesRef]);
  const latestReadings = useTimeSeriesLatestReadings(seriesRefs, tsView);
  const latest = latestReadings.readings.get(instanceKey(seriesRef)) ?? undefined;
  const latestLoading = latestReadings.status === "pending";

  const sparklineSeries: CogniteTimeSeriesInstance =
    instance ?? (seriesRef as CogniteTimeSeriesInstance);

  const sparklineQuery = useTimeSeriesTrendQuery(
    sparklineSeries,
    trendPeriod,
    Boolean(instance && !isString)
  );

  const trendTimeDomain = getTrendTimeDomain(trendPeriod);

  const displayName = instance?.name || instance?.externalId || card.timeSeriesName;
  const unitCatalog = useUnitCatalog();
  // Same inputs and order as the tag on the blueprint, with the loaded instance as the last resort.
  const unit = readingUnitLabel(latest, instance, unitCatalog) ?? "";

  const metadataRows = useMemo(() => {
    if (!instanceRecord) return [];
    return visibleFields
      .filter((key) => !isBuiltInCardFieldKey(key))
      .filter((key) => !(showDescriptionBlock && key === "description"))
      .map((key) => {
        const formatted = formatMetadataRow(key, instanceRecord[key], unit);
        const isEmpty = formatted === undefined;
        return {
          key,
          label: labelForCardFieldKey(key, fieldLabelByKey.get(key)),
          value: isEmpty ? EMPTY_CARD_FIELD_VALUE : formatted,
          isEmpty,
        };
      });
  }, [visibleFields, instanceRecord, fieldLabelByKey, showDescriptionBlock, unit]);

  const filteredRuleOutputs = useMemo(() => {
    if (!ruleOutputs || !ruleGraphBlueprint) return [];

    return selectTsFiredRuleOutputsForDisplay(
      ruleGraphBlueprint,
      card.shapeId,
      card.timeSeriesExternalId,
      ruleOutputs
    );
  }, [ruleOutputs, ruleGraphBlueprint, card.shapeId, card.timeSeriesExternalId]);

  // The reading is coloured by the rule evaluation's result, the same one that tints the chip.
  const readingColor = latest == null ? undefined : filteredRuleOutputs[0]?.fill;

  const sparklineBand = useMemo(
    () =>
      extractSparklineBand(
        ruleGraphBlueprint,
        card.shapeId,
        card.timeSeriesExternalId,
        ruleOutputs
      ),
    [ruleGraphBlueprint, card.shapeId, card.timeSeriesExternalId, ruleOutputs]
  );

  const sparklineBands = useMemo(
    () =>
      extractSparklineBands(
        ruleGraphBlueprint,
        card.shapeId,
        card.timeSeriesExternalId,
        ruleOutputs
      ),
    [ruleGraphBlueprint, card.shapeId, card.timeSeriesExternalId, ruleOutputs]
  );

  const thresholds = useMemo(
    () =>
      resolveSparklineThresholdLines(
        ruleGraphBlueprint,
        card.shapeId,
        ruleOutputs,
        card.timeSeriesExternalId,
        sparklineBand
      ),
    [ruleGraphBlueprint, card.shapeId, card.timeSeriesExternalId, ruleOutputs, sparklineBand]
  );

  const chartHeight = 200;
  const axisHeight = 26;

  const connector = useMemo(() => {
    const cardRect: StageRect = {
      x: card.position.x,
      y: card.position.y,
      width: cardSize.w,
      height: cardSize.h,
    };
    return computeLeaderLinePoints(
      cardRect,
      shapeRect,
      card.linkAnchor,
      stageBounds,
      isShapeHidden
    );
  }, [
    card.position.x,
    card.position.y,
    cardSize.w,
    cardSize.h,
    shapeRect,
    card.linkAnchor,
    stageBounds,
    isShapeHidden,
  ]);

  return (
    <>
      {connector ? (
        <TimeSeriesConnectorOverlay data-testid="timeseries-connector-overlay">
          <svg
            aria-hidden
            width="100%"
            height="100%"
            className="absolute inset-0 w-full h-full pointer-events-none"
          >
            <title>Connector line</title>
            <line
              x1={connector.x1}
              y1={connector.y1}
              x2={connector.x2}
              y2={connector.y2}
              stroke="var(--cogs-greyscale-grey4, #b8b8b8)"
              strokeWidth={1.25}
              strokeDasharray="5 4"
              vectorEffect="non-scaling-stroke"
            />
          </svg>
        </TimeSeriesConnectorOverlay>
      ) : null}
      <TimeSeriesCardWrapper
        ref={wrapperRef}
        $x={card.position.x}
        $y={card.position.y}
        $maxHeight={maxHeight != null ? Math.min(620, Math.max(0, maxHeight - 16)) : undefined}
        data-testid="timeseries-card-wrapper"
        {...CARD_NATIVE_SELECT_PROPS}
      >
        <CardHeader
          onPointerDown={onHeaderPointerDown}
          onPointerMove={onHeaderPointerMove}
          onPointerUp={onHeaderPointerEnd}
          onPointerCancel={onHeaderPointerEnd}
        >
          <CardHeaderTopRow>
            <CardDragGrip />
            <CardTitle title={displayName}>{displayName}</CardTitle>
            <CardHeaderClose>
              <Tooltip content="Close">
                <Button
                  type="ghost"
                  size="small"
                  aria-label="Close time series card"
                  icon="Close"
                  onClick={onClose}
                />
              </Tooltip>
            </CardHeaderClose>
          </CardHeaderTopRow>
          <CardHeaderBottomRow>
            <CardHeaderActionsSlot
              headerActions={headerActions}
              onChooseFields={toggleFieldPicker}
            />
          </CardHeaderBottomRow>
        </CardHeader>
        {showPicker && (
          <CardFieldPicker
            title="Customize"
            subject={`Time series card · ${timeSeriesView.externalId}`}
            topSection={
              ornateViewerRef && card.shapeId ? (
                <CardTagDisplaySection shapeId={card.shapeId} ornateViewerRef={ornateViewerRef} />
              ) : null
            }
            fieldsHeading="Card fields"
            description="Just for you, on every time series card in this view."
            groups={fieldGroups}
            visibleKeys={visibleFields}
            onToggle={toggleField}
            disabledReasonForKey={isToggleBlocked}
            onClose={() => setShowPicker(false)}
            error={viewPropsQuery.isError}
            onRetry={() => void viewPropsQuery.refetch()}
          />
        )}
        <CardContent>
          {(metadataRows.length > 0 || detailQuery.isLoading) && (
            <MetadataBlock>
              {detailQuery.isLoading ? (
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 8,
                    fontSize: 12,
                    color: "var(--cogs-text-tertiary)",
                  }}
                >
                  <Icon type="Loader" size={14} />
                  Loading…
                </div>
              ) : (
                metadataRows.map((row) => (
                  <MetaRow key={row.key}>
                    <MetaLabel>{row.label}</MetaLabel>
                    <MetaValue $empty={row.isEmpty}>{row.value}</MetaValue>
                  </MetaRow>
                ))
              )}
            </MetadataBlock>
          )}

          {showDescriptionBlock ? (
            <div>
              <SectionTitle>Description</SectionTitle>
              <DescriptionBlock>{instance?.description}</DescriptionBlock>
            </div>
          ) : null}

          {showLatestValue && (
            <div>
              <SectionTitle>{isString ? "Latest value" : "Current reading"}</SectionTitle>
              {latestLoading ? (
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    gap: 8,
                    fontSize: 12,
                    color: "var(--cogs-text-tertiary)",
                  }}
                >
                  <Icon type="Loader" size={14} />
                  Loading…
                </div>
              ) : latest != null ? (
                <>
                  <DescriptionBlock
                    style={
                      isString
                        ? undefined
                        : {
                            fontSize: 15,
                            fontWeight: 600,
                            color: readingColor ?? "var(--cogs-text-primary)",
                          }
                    }
                  >
                    {formatReading(latest.value, unit)}
                  </DescriptionBlock>
                  {latest.timestamp != null && (
                    <LastUpdated>Last updated {formatTimestamp(latest.timestamp)}</LastUpdated>
                  )}
                </>
              ) : (
                <MetaValue $empty>{EMPTY_CARD_FIELD_VALUE}</MetaValue>
              )}
            </div>
          )}

          {showTrend && !isString && (
            <div>
              <SectionTitle>Trend</SectionTitle>
              <PeriodRow>
                {PERIOD_OPTIONS.map((opt) => (
                  <Button
                    key={opt.id}
                    className="timeseries-period-btn"
                    type={trendPeriod === opt.id ? "primary" : "secondary"}
                    size="small"
                    onClick={() => setTrendPeriod(opt.id)}
                  >
                    {opt.label}
                  </Button>
                ))}
              </PeriodRow>
              <SparklinePanel>
                {sparklineQuery.isLoading ? (
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      justifyContent: "center",
                      padding: "48px 0",
                    }}
                  >
                    <Icon type="Loader" size={20} />
                  </div>
                ) : sparklineQuery.error ? (
                  <span
                    style={{
                      fontSize: 11,
                      fontStyle: "italic",
                      color: "var(--cogs-text-tertiary)",
                    }}
                  >
                    Unable to load trend data
                  </span>
                ) : !sparklineQuery.data?.length ? (
                  <span
                    style={{
                      fontSize: 11,
                      fontStyle: "italic",
                      color: "var(--cogs-text-tertiary)",
                    }}
                  >
                    {PERIOD_EMPTY_COPY[trendPeriod]}
                  </span>
                ) : (
                  <>
                    <SparklineChart
                      data={sparklineQuery.data}
                      chartHeight={chartHeight}
                      axisHeight={axisHeight}
                      unit={unit}
                      thresholds={thresholds}
                      bands={sparklineBands.length > 0 ? sparklineBands : undefined}
                      showYAxis
                      timeDomain={trendTimeDomain}
                    />
                    <div
                      style={{
                        fontSize: 10,
                        color: "var(--cogs-text-tertiary)",
                        marginTop: 4,
                        textAlign: "right",
                      }}
                    >
                      Chart shows daily averages
                    </div>
                  </>
                )}
              </SparklinePanel>
            </div>
          )}

          {(showAppliedRules || showRuleDetails) && (
            <AppliedRulesRecommendationsSection
              blueprint={ruleGraphBlueprint}
              ruleOutputs={filteredRuleOutputs}
              visibleFields={visibleFields}
              showFired={showAppliedRules}
              shapeId={card.shapeId}
              context="Time Series"
              timeSeriesExternalId={card.timeSeriesExternalId}
            />
          )}
        </CardContent>
      </TimeSeriesCardWrapper>
    </>
  );
};
