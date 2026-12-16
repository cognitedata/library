import { useTimeSeriesLatestReadings } from "@/Blueprint/hooks/useQuery/timeSeriesLatestCache";
import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import { instanceKey } from "@/utils/cdf/data-sources/read-values";
import type { LatestReading } from "@/utils/cdf/data-sources/time-series-latest";
import { readingUnitLabel } from "@/utils/cdf/unit-label";
import type { AggregatedDataPoint } from "@/utils/timeseries";
import { formatReading, formatTimestamp } from "@/utils/timeseries";
import { Button, Icon, Tooltip } from "@cognite/cogs.js";
import { useCallback, useMemo, useRef } from "react";

import {
  CardFieldPicker,
  type CardHeaderActionsProp,
  CardHeaderActionsSlot,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import {
  AppliedRulesRecommendationsSection,
  hasVisibleRuleDetail,
} from "@/Blueprint/components/RecommendationBlock/RecommendationBlock";
import { CARD_NATIVE_SELECT_PROPS } from "@/Blueprint/components/cardNativeSelect";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import {
  useAssetDetailsQuery,
  useAssetSparklineQuery,
  useAssetTimeSeriesQuery,
} from "@/Blueprint/hooks/useQuery/useAssetCardQuery";
import type { CogniteTimeSeriesInstance } from "@/Blueprint/hooks/useQuery/useAssetCardQuery";
import { useRelationPropertiesQuery } from "@/Blueprint/hooks/useQuery/useRelationPropertiesQuery";
import { resolveAssetCardFields, resolvedAppView } from "@/Blueprint/service/app-settings.service";
import { resolveRuleGraphBlueprint } from "@/Blueprint/state";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import {
  EMPTY_CARD_FIELD_VALUE,
  formatCardFieldValue,
  labelForCardFieldKey,
} from "@/Blueprint/utils/card-field-display";
import {
  ASSET_CARD_BUILT_IN_FIELDS,
  ASSET_CARD_SECTION_FIELDS,
  CARD_SECTION_KEYS,
  buildCardFieldGroups,
  isBuiltInCardFieldKey,
} from "@/Blueprint/utils/card-field-groups";
import {
  buildViewCardFieldStorageKey,
  mergeCardFieldLists,
  unionCardFieldKeys,
} from "@/Blueprint/utils/card-field-storage";
import { selectAssetFiredRuleOutputsForDisplay } from "@/Blueprint/utils/rule-thresholds";
import { SparklineChart } from "@/Blueprint/utils/sparkline-chart";
import { isListableCardPropertyCategory } from "@/Blueprint/utils/view-property-category";
import { useAppConfig } from "@/contexts/AppConfigContext";

import { CardDragGrip } from "./CardDragGrip";
import {
  AssetCardWrapper,
  CardContent,
  CardHeader,
  CardHeaderBottomRow,
  CardHeaderClose,
  CardHeaderTopRow,
  CardTitle,
  EmptyState,
  MetaLabel,
  MetaRow,
  MetaValue,
  MetadataBlock,
  SectionTitle,
  SparklineWrapper,
  TimeSeriesName,
  TimeSeriesRow,
  TimeSeriesRowHeader,
  TimeSeriesSection,
  TimeSeriesTimestamp,
} from "./elements";

type AssetCardProps = {
  assetExternalId: string;
  assetSpace?: string;
  assetName: string;
  /** Scalar asset binding properties from enabled rule groups (e.g. materialGroup when Metallurgy is on). */
  ruleContextFieldKeys?: string[];
  blueprint?: BlueprintDefinition;
  ruleOutputs?: RuleOutput[];
  /**
   * What the rules read for this shape, by property name (`ruleFieldValuesByProperty`). A rule
   * field shows this value first, so the card always matches the rule, whichever view it binds.
   */
  ruleFieldValues?: Readonly<Record<string, unknown>>;
  position: { x: number; y: number };
  onClose: () => void;
  onPositionChange?: (position: { x: number; y: number }) => void;
  parentShapeId?: string;
  addedTimeSeriesIds?: Set<string>;
  onAddTimeSeriesToCanvas?: (ts: CogniteTimeSeriesInstance) => void;
  /** Link, comment, and delete controls shown before the close button. */
  headerActions?: CardHeaderActionsProp;
};

const SparklineEmpty = ({ message }: { message: string }) => (
  <SparklineWrapper>
    <span
      style={{
        fontSize: "11px",
        color: "var(--cogs-text-tertiary)",
        fontStyle: "italic",
      }}
    >
      {message}
    </span>
  </SparklineWrapper>
);

const Sparkline = ({
  data,
  isLoading,
  isError,
  isString,
  unit,
}: {
  data?: AggregatedDataPoint[];
  isLoading: boolean;
  isError: boolean;
  isString?: boolean;
  unit?: string;
}) => {
  if (isString) {
    return null;
  }

  if (isLoading) {
    return (
      <SparklineWrapper>
        <Icon type="Loader" size={16} />
      </SparklineWrapper>
    );
  }

  if (isError) {
    return <SparklineEmpty message="Unable to load trend data" />;
  }

  if (!data || data.length === 0) {
    return <SparklineEmpty message="No datapoints in the last 6 months" />;
  }

  const numericPoints = data.filter((p) => typeof p.average === "number");
  if (numericPoints.length === 0) {
    return <SparklineEmpty message="No numeric datapoints available" />;
  }

  return (
    <SparklineWrapper>
      <SparklineChart data={data} chartHeight={44} axisHeight={16} unit={unit} />
    </SparklineWrapper>
  );
};

const TimeSeriesRowItem = ({
  timeSeries,
  latest,
  showAddToBlueprint,
  isAlreadyOnCanvas,
  onAddToBlueprint,
}: {
  timeSeries: CogniteTimeSeriesInstance;
  latest?: LatestReading | null;
  showAddToBlueprint: boolean;
  isAlreadyOnCanvas: boolean;
  onAddToBlueprint?: (ts: CogniteTimeSeriesInstance) => void;
}) => {
  const isString =
    (timeSeries as Record<string, unknown>).isString === true ||
    (timeSeries as Record<string, unknown>).type === "string";
  const sparklineQuery = useAssetSparklineQuery(timeSeries, true);
  const unitCatalog = useUnitCatalog();
  const unit = readingUnitLabel(latest, timeSeries, unitCatalog) ?? "";

  return (
    <TimeSeriesRow>
      <div
        style={{
          display: "flex",
          flexDirection: "column",
          gap: "2px",
        }}
      >
        <TimeSeriesRowHeader>
          <TimeSeriesName>{timeSeries.name || timeSeries.externalId}</TimeSeriesName>
          {showAddToBlueprint && onAddToBlueprint && (
            <Tooltip content={isAlreadyOnCanvas ? "Already added" : "Add time series"}>
              <span className="inline-flex">
                <Button
                  type="ghost"
                  icon="Add"
                  aria-label="Add time series to blueprint"
                  disabled={isAlreadyOnCanvas}
                  onClick={(e) => {
                    e.stopPropagation();
                    if (!isAlreadyOnCanvas) onAddToBlueprint(timeSeries);
                  }}
                />
              </span>
            </Tooltip>
          )}
        </TimeSeriesRowHeader>
        {timeSeries.description && (
          <div
            style={{
              fontSize: "12px",
              lineHeight: "1.4",
              color: "var(--cogs-text-secondary)",
            }}
          >
            {timeSeries.description}
          </div>
        )}
      </div>

      {!isString && latest?.timestamp != null && (
        <TimeSeriesTimestamp>Last updated {formatTimestamp(latest.timestamp)}</TimeSeriesTimestamp>
      )}

      {isString && (
        <div
          style={{
            display: "flex",
            flexDirection: "column",
            gap: "4px",
          }}
        >
          {latest != null && (
            <span
              style={{
                fontSize: "13px",
                fontWeight: 500,
                lineHeight: 1.35,
                color: "var(--cogs-text-primary)",
                wordBreak: "break-word",
              }}
            >
              {formatReading(latest.value, unit)}
            </span>
          )}
          {latest?.timestamp != null && (
            <TimeSeriesTimestamp>
              Last updated {formatTimestamp(latest.timestamp)}
            </TimeSeriesTimestamp>
          )}
        </div>
      )}

      <Sparkline
        data={sparklineQuery.data}
        isLoading={sparklineQuery.isLoading}
        isError={!!sparklineQuery.error}
        isString={isString}
        unit={unit}
      />
    </TimeSeriesRow>
  );
};

export const AssetCard = ({
  assetExternalId,
  assetSpace,
  assetName,
  position,
  onClose,
  onPositionChange,
  parentShapeId,
  addedTimeSeriesIds,
  onAddTimeSeriesToCanvas,
  headerActions,
  ruleContextFieldKeys = [],
  blueprint,
  ruleOutputs,
  ruleFieldValues,
}: AssetCardProps) => {
  const { config, isLoading: isConfigLoading } = useAppConfig();
  const ruleGraphBlueprint = resolveRuleGraphBlueprint(blueprint);
  const assetView = resolvedAppView(config, "Asset");
  const deploymentDefaultFields = useMemo(
    () => mergeCardFieldLists(resolveAssetCardFields(config), ruleContextFieldKeys),
    [config, ruleContextFieldKeys]
  );
  const fieldStorageKey = useMemo(
    () =>
      assetView
        ? buildViewCardFieldStorageKey("asset-card-fields", assetView)
        : "asset-card-fields:default",
    [assetView]
  );

  const viewPropsQuery = useRelationPropertiesQuery(
    assetView?.space ?? "",
    assetView?.externalId ?? "",
    assetView?.version ?? ""
  );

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
        startX: position.x,
        startY: position.y,
      };
    },
    [onPositionChange, position.x, position.y]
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

  const assetQuery = useAssetDetailsQuery(assetExternalId, assetSpace);
  const timeSeriesQuery = useAssetTimeSeriesQuery(
    assetExternalId,
    assetSpace,
    assetQuery.data,
    !assetQuery.isLoading
  );

  const timeSeries = timeSeriesQuery.data ?? [];
  // The shared per-series cache: the chip, the time series card and the rules read the same entries.
  const timeSeriesView = resolvedAppView(config, "Time Series");
  const latestReadings = useTimeSeriesLatestReadings(
    useMemo(
      () =>
        timeSeries.map((series) => ({
          externalId: series.externalId,
          space: series.space?.trim() || timeSeriesView.space,
        })),
      [timeSeries, timeSeriesView.space]
    ),
    timeSeriesView
  );

  const assetRecord = assetQuery.data as Record<string, unknown> | null | undefined;

  const relationPropertyKeys = useMemo(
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
    () =>
      unionCardFieldKeys(
        viewPropertyIdentifiers,
        assetRecord,
        ruleContextFieldKeys,
        relationPropertyKeys
      ),
    [viewPropertyIdentifiers, assetRecord, ruleContextFieldKeys, relationPropertyKeys]
  );

  const fieldsLoaded = !viewPropsQuery.isLoading && !assetQuery.isLoading;
  const { visibleFields, toggleField, isToggleBlocked, showPicker, setShowPicker } =
    useCardFieldPreferences({
      storageKey: fieldStorageKey,
      defaultFields: deploymentDefaultFields,
      availableKeys: availableFieldKeys,
      availableLoaded: fieldsLoaded,
      builtInFields: ASSET_CARD_BUILT_IN_FIELDS,
      // The defaults come from the deployment's config: wait for it before recording any choice.
      ready: fieldsLoaded && !isConfigLoading,
    });
  const showPickerRef = useRef(showPicker);
  showPickerRef.current = showPicker;
  const toggleFieldPicker = useCallback(
    () => setShowPicker(!showPickerRef.current),
    [setShowPicker]
  );
  const fieldGroups = useMemo(
    () =>
      buildCardFieldGroups(
        availableFieldKeys,
        (key) => labelForCardFieldKey(key, fieldLabelByKey.get(key)),
        ASSET_CARD_SECTION_FIELDS
      ),
    [availableFieldKeys, fieldLabelByKey]
  );
  const showLinkedTimeSeries = visibleFields.includes(CARD_SECTION_KEYS.linkedTimeSeries);
  const showAppliedRules = visibleFields.includes(CARD_SECTION_KEYS.appliedRules);
  const showRuleDetails = hasVisibleRuleDetail(visibleFields);

  const displayName = assetQuery.data?.name || assetName;

  const metadataRows = useMemo(() => {
    if (!assetRecord && !ruleFieldValues) return [];
    return visibleFields
      .filter((key) => !isBuiltInCardFieldKey(key))
      .map((key) => {
        const formatted =
          formatCardFieldValue(ruleFieldValues?.[key]) ?? formatCardFieldValue(assetRecord?.[key]);
        const isEmpty = formatted === undefined;
        return {
          key,
          label: labelForCardFieldKey(key, fieldLabelByKey.get(key)),
          value: isEmpty ? EMPTY_CARD_FIELD_VALUE : formatted,
          isEmpty,
        };
      });
  }, [visibleFields, assetRecord, ruleFieldValues, fieldLabelByKey]);

  const appliedRuleOutputs = useMemo(() => {
    if (!ruleOutputs || !ruleGraphBlueprint || !parentShapeId) return [];
    return selectAssetFiredRuleOutputsForDisplay(ruleGraphBlueprint, parentShapeId, ruleOutputs);
  }, [ruleOutputs, ruleGraphBlueprint, parentShapeId]);

  return (
    <AssetCardWrapper $x={position.x} $y={position.y} {...CARD_NATIVE_SELECT_PROPS}>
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
                aria-label="Close asset card"
                icon="Close"
                onClick={onClose}
              />
            </Tooltip>
          </CardHeaderClose>
        </CardHeaderTopRow>
        <CardHeaderBottomRow>
          <CardHeaderActionsSlot headerActions={headerActions} onChooseFields={toggleFieldPicker} />
        </CardHeaderBottomRow>
      </CardHeader>
      {showPicker && (
        <CardFieldPicker
          title="Customize"
          subject={`Asset card · ${assetView.externalId}`}
          fieldsHeading="Card fields"
          description="Just for you, on every asset card in this view."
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
        {(metadataRows.length > 0 || assetQuery.isLoading) && (
          <MetadataBlock>
            {assetQuery.isLoading ? (
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  gap: "6px",
                  padding: "4px 0",
                  fontSize: "12px",
                  color: "var(--cogs-text-tertiary)",
                }}
              >
                <Icon type="Loader" size={14} />
                Loading details...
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

        {showLinkedTimeSeries && (
          <TimeSeriesSection>
            <SectionTitle>Linked time series</SectionTitle>
            {timeSeriesQuery.isLoading ? (
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  gap: "6px",
                  padding: "4px 0",
                  fontSize: "12px",
                  color: "var(--cogs-text-tertiary)",
                }}
              >
                <Icon type="Loader" size={14} />
                Loading time series...
              </div>
            ) : timeSeries.length === 0 ? (
              <EmptyState>No linked time series</EmptyState>
            ) : (
              timeSeries.map((series) => (
                <TimeSeriesRowItem
                  key={series.externalId}
                  timeSeries={series}
                  latest={latestReadings.readings.get(
                    instanceKey({
                      externalId: series.externalId,
                      space: series.space?.trim() || timeSeriesView.space,
                    })
                  )}
                  showAddToBlueprint={Boolean(parentShapeId && onAddTimeSeriesToCanvas)}
                  isAlreadyOnCanvas={Boolean(addedTimeSeriesIds?.has(series.externalId))}
                  onAddToBlueprint={onAddTimeSeriesToCanvas}
                />
              ))
            )}
          </TimeSeriesSection>
        )}

        {(showAppliedRules || showRuleDetails) && (
          <AppliedRulesRecommendationsSection
            blueprint={ruleGraphBlueprint}
            ruleOutputs={appliedRuleOutputs}
            visibleFields={visibleFields}
            showFired={showAppliedRules}
            shapeId={parentShapeId}
            context="Asset"
          />
        )}
      </CardContent>
    </AssetCardWrapper>
  );
};
