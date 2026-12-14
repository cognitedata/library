import {
  BulkSelectHeader,
  BulkSelectToggle,
} from "@/Blueprint/components/SelectionList/BulkSelectHeader";
import { SectionHeading } from "@/Blueprint/components/SelectionList/SectionHeading";
import {
  Checkbox,
  EmptyHint,
  FilterBar,
  GroupActions,
  GroupIcon,
  GroupName,
  GroupRow,
  GroupTitle,
  ItemDescription,
  ItemLabel,
  ItemRow,
  ItemText,
  ItemTitle,
  ItemTrailing,
  ListCard,
  ListRows,
  MetaSmall,
  ModalInner,
  NativeSelect,
  SearchInput,
  SectionBlock,
} from "@/Blueprint/components/SelectionList/selectionListStyles";
import { BLUEPRINT_LABEL, TIME_SERIES_LABEL_INLINE } from "@/Blueprint/consts/timeSeriesLabel";
import {
  type AssetWithTimeSeries,
  UNLINKED_POPULATE_SHAPE_ID,
  usePopulateTimeSeries,
} from "@/Blueprint/hooks/usePopulateTimeSeries";
import { useUnitCatalog } from "@/Blueprint/hooks/useQuery/useUnitCatalog";
import type { RuleGroup } from "@/Blueprint/typings";
import { timeSeriesTag } from "@/Blueprint/utils/timeSeriesSource";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { resolveTimeSeriesUnitLabel } from "@/utils/cdf/unit-label";
import { Button, Icon, Modal } from "@cognite/cogs.js";
import { useQuery } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useState } from "react";

const UNLINKED_SECTION_HELP =
  "Time series referenced by a rule on this Blueprint that aren't linked to an asset currently on the Blueprint.";

type AssetShape = {
  shapeId: string;
  assetExternalId: string;
  assetSpace?: string;
  assetName?: string;
};

function tsMatchesFilterIds(ts: CogniteTimeSeriesInstance, ids: Set<string>): boolean {
  if (ids.has(ts.externalId)) return true;
  const tag = timeSeriesTag(ts);
  return Boolean(tag && ids.has(tag));
}

export type PopulateTimeSeriesModalProps = {
  isOpen: boolean;
  assetShapes: AssetShape[];
  existingTsExternalIds: Set<string>;
  canvasTsTags: Set<string>;
  ruleTags: string[];
  blueprintExternalId: string;
  listGlobalGroups: (
    blueprintExternalId: string,
    linked: string[]
  ) => Promise<Array<{ id: string; name: string; tags?: string[] }>>;
  listGlobalBundles: () => Promise<Array<{ id: string; name: string; ruleGroupIds: string[] }>>;
  onClose: () => void;
  onConfirm: (params: {
    selections: Array<{ shapeId: string; timeseries: CogniteTimeSeriesInstance }>;
    ruleGroups: RuleGroup[];
    shapeAssignments: Record<string, string[]>;
    saveToLibrary: boolean;
  }) => void;
};

export function PopulateTimeSeriesModal({
  isOpen,
  assetShapes,
  existingTsExternalIds,
  canvasTsTags,
  ruleTags,
  blueprintExternalId,
  listGlobalGroups,
  listGlobalBundles,
  onClose,
  onConfirm,
}: PopulateTimeSeriesModalProps) {
  const {
    assetsWithTs,
    unlinkedTimeseries,
    isLoadingLinked,
    isLoadingUnlinked,
    isSelected,
    isOnCanvas,
    toggleItem,
    selectAllForAsset,
    deselectAllForAsset,
    selectAllLinked,
    deselectAllLinked,
    selectAllUnlinked,
    deselectAllUnlinked,
    selections,
    buildRuleGroups,
    preSelectFromRules,
    resetSelections,
  } = usePopulateTimeSeries(assetShapes, existingTsExternalIds, {
    canvasTsTags,
    ruleTags,
    isOpen,
  });

  useEffect(() => {
    if (isOpen) resetSelections();
  }, [isOpen, resetSelections]);

  const [expanded, setExpanded] = useState<Record<string, boolean>>({});
  const toggleExpanded = (shapeId: string) =>
    setExpanded((e) => ({ ...e, [shapeId]: !e[shapeId] }));

  const [searchText, setSearchText] = useState("");
  const [filterMode, setFilterMode] = useState<"none" | "all-library" | string>("none");

  const { data: libraryGroups = [], isLoading: isLoadingLibrary } = useQuery({
    queryKey: ["library-rule-groups-for-filter", blueprintExternalId],
    queryFn: () => listGlobalGroups(blueprintExternalId, []),
    enabled: isOpen,
    staleTime: 60_000,
  });

  const { data: globalBundles = [], isLoading: isLoadingBundles } = useQuery({
    queryKey: ["global-bundles-for-filter", blueprintExternalId],
    queryFn: () => listGlobalBundles(),
    enabled: isOpen,
    staleTime: 60_000,
  });

  useEffect(() => {
    if (!isOpen) {
      setFilterMode("none");
      setSearchText("");
    }
  }, [isOpen]);

  const filteredTsIds = useMemo(() => {
    if (filterMode === "none") return null;

    const ids = new Set<string>();

    if (filterMode === "all-library") {
      for (const group of libraryGroups) {
        for (const tag of group.tags ?? []) {
          ids.add(tag);
        }
      }
    } else {
      const bundle = globalBundles.find((b) => b.id === filterMode);
      if (bundle) {
        const bundleGroupIds = new Set(bundle.ruleGroupIds);
        for (const group of libraryGroups) {
          if (bundleGroupIds.has(group.id)) {
            for (const tag of group.tags ?? []) {
              ids.add(tag);
            }
          }
        }
      }
    }

    return ids.size > 0 ? ids : null;
  }, [filterMode, libraryGroups, globalBundles]);

  const handleFilterModeChange = useCallback(
    (newMode: string) => {
      setFilterMode(newMode as "none" | "all-library" | string);

      if (newMode === "none") {
        // Drop the previous filter's picks; anything picked by hand stays.
        preSelectFromRules(new Map());
      } else {
        let selectedIds: Set<string>;
        if (newMode === "all-library") {
          selectedIds = new Set<string>();
          for (const group of libraryGroups) {
            for (const tag of group.tags ?? []) {
              selectedIds.add(tag);
            }
          }
        } else {
          selectedIds = new Set<string>();
          const bundle = globalBundles.find((b) => b.id === newMode);
          if (bundle) {
            const bundleGroupIds = new Set(bundle.ruleGroupIds);
            for (const group of libraryGroups) {
              if (bundleGroupIds.has(group.id)) {
                for (const tag of group.tags ?? []) {
                  selectedIds.add(tag);
                }
              }
            }
          }
        }

        const rulesMap = new Map<string, []>();
        for (const id of selectedIds) rulesMap.set(id, []);
        preSelectFromRules(rulesMap);
      }
    },
    [libraryGroups, globalBundles, preSelectFromRules]
  );

  const isFiltered = searchText.trim().length > 0 || filterMode !== "none";
  const q = searchText.trim().toLowerCase();

  const filteredAssets = useMemo(() => {
    let list = assetsWithTs;

    if (filteredTsIds !== null && filteredTsIds.size > 0) {
      list = list
        .map((asset) => ({
          ...asset,
          timeseries: asset.timeseries.filter((ts) => tsMatchesFilterIds(ts, filteredTsIds)),
        }))
        .filter((asset) => asset.timeseries.length > 0);
    }

    if (q) {
      list = list
        .map((asset) => {
          const assetMatch =
            asset.assetName.toLowerCase().includes(q) ||
            asset.assetExternalId.toLowerCase().includes(q);
          const matchingTs = assetMatch
            ? asset.timeseries
            : asset.timeseries.filter(
                (ts) =>
                  (ts.name ?? "").toLowerCase().includes(q) ||
                  ts.externalId.toLowerCase().includes(q) ||
                  (ts.description ?? "").toLowerCase().includes(q)
              );
          return { ...asset, timeseries: matchingTs };
        })
        .filter((asset) => asset.timeseries.length > 0);
    }

    return list;
  }, [assetsWithTs, filteredTsIds, q]);

  const filteredUnlinked = useMemo(() => {
    let list = unlinkedTimeseries;

    if (filteredTsIds !== null && filteredTsIds.size > 0) {
      list = list.filter((ts) => tsMatchesFilterIds(ts, filteredTsIds));
    }

    if (q) {
      list = list.filter(
        (ts) =>
          (ts.name ?? "").toLowerCase().includes(q) ||
          ts.externalId.toLowerCase().includes(q) ||
          (ts.description ?? "").toLowerCase().includes(q)
      );
    }

    return list;
  }, [filteredTsIds, q, unlinkedTimeseries]);

  const isGroupOpen = (shapeId: string) => isFiltered || !!expanded[shapeId];

  const handleConfirm = () => {
    const { ruleGroups, shapeAssignments } = buildRuleGroups(new Map(), false);
    onConfirm({
      selections: selections.map((s) => ({ shapeId: s.shapeId, timeseries: s.timeseries })),
      ruleGroups,
      shapeAssignments,
      saveToLibrary: false,
    });
    onClose();
  };

  const totalLinkedTs = assetsWithTs.reduce((n, a) => n + a.timeseries.length, 0);
  const filteredLinkedTs = filteredAssets.reduce((n, a) => n + a.timeseries.length, 0);
  const selectedCount = selections.length;

  const assetCountLabel = (n: number) => `${n} ${n === 1 ? "asset" : "assets"}`;

  const linkedSummaryMeta = isLoadingLinked
    ? "Loading…"
    : isFiltered
      ? `Showing ${filteredLinkedTs} of ${totalLinkedTs} ${TIME_SERIES_LABEL_INLINE} on ${filteredAssets.length} of ${assetCountLabel(assetsWithTs.length)}`
      : `${totalLinkedTs} ${TIME_SERIES_LABEL_INLINE} on ${assetCountLabel(assetsWithTs.length)}`;

  const unlinkedSummaryMeta = isLoadingUnlinked
    ? "Loading…"
    : isFiltered
      ? `Showing ${filteredUnlinked.length} of ${unlinkedTimeseries.length} ${TIME_SERIES_LABEL_INLINE}`
      : `${unlinkedTimeseries.length} ${TIME_SERIES_LABEL_INLINE}`;

  let selectableLinkedCount = 0;
  let selectedLinkedCount = 0;
  for (const asset of filteredAssets) {
    for (const ts of asset.timeseries) {
      if (isOnCanvas(ts)) continue;
      selectableLinkedCount += 1;
      if (isSelected(asset.shapeId, ts.externalId)) selectedLinkedCount += 1;
    }
  }
  const allLinkedSelected =
    selectableLinkedCount > 0 && selectedLinkedCount === selectableLinkedCount;

  const selectableUnlinked = filteredUnlinked.filter((ts) => !isOnCanvas(ts));
  const selectedUnlinkedCount = selectableUnlinked.filter((ts) =>
    isSelected(UNLINKED_POPULATE_SHAPE_ID, ts.externalId)
  ).length;
  const allUnlinkedSelected =
    selectableUnlinked.length > 0 && selectedUnlinkedCount === selectableUnlinked.length;

  // Selected items the current search or filter hides; they are still added on confirm.
  const visibleSelectedCount = selectedLinkedCount + selectedUnlinkedCount;
  const hiddenSelectedCount = Math.max(0, selections.length - visibleSelectedCount);

  const modalTitle = `Add ${TIME_SERIES_LABEL_INLINE} to ${BLUEPRINT_LABEL}`;
  const confirmLabel =
    selectedCount > 0
      ? `Add ${selectedCount} ${TIME_SERIES_LABEL_INLINE}`
      : `Add to ${BLUEPRINT_LABEL}`;

  return (
    <Modal
      visible={isOpen}
      title={modalTitle}
      onCancel={onClose}
      width={640}
      footer={[
        <Button key="cancel" type="ghost" onClick={onClose}>
          Cancel
        </Button>,
        <Button key="confirm" type="primary" onClick={handleConfirm} disabled={selectedCount === 0}>
          {confirmLabel}
        </Button>,
      ]}
    >
      <ModalInner>
        <FilterBar>
          <SearchInput
            placeholder={`Search assets or ${TIME_SERIES_LABEL_INLINE}…`}
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
          />

          <NativeSelect
            value={filterMode}
            onChange={(e) => handleFilterModeChange(e.target.value)}
            disabled={
              isLoadingLibrary ||
              isLoadingBundles ||
              (globalBundles.length === 0 && filteredTsIds === null)
            }
          >
            <option value="none">No filter</option>
            <option value="all-library">All library rules</option>
            {globalBundles.map((bundle) => (
              <option key={bundle.id} value={bundle.id}>
                {bundle.name}
              </option>
            ))}
          </NativeSelect>
        </FilterBar>
        {selectedCount > 0 && (
          <p className="m-0 text-xs text-muted-foreground" data-testid="populate-selection-summary">
            {`${selectedCount} selected`}
            {hiddenSelectedCount > 0
              ? ` (${hiddenSelectedCount} hidden by the current search or filter)`
              : ""}
          </p>
        )}

        <SectionBlock>
          <SectionHeading
            title={`Linked to asset on ${BLUEPRINT_LABEL}`}
            meta={linkedSummaryMeta}
          />

          <div data-testid="populate-linked-section-body">
            {!isLoadingLinked && filteredAssets.length === 0 && assetsWithTs.length === 0 && (
              <EmptyHint>
                {`No ${TIME_SERIES_LABEL_INLINE} found linked to asset shapes on the blueprint.`}
              </EmptyHint>
            )}

            {!isLoadingLinked && filteredAssets.length === 0 && assetsWithTs.length > 0 && (
              <EmptyHint>{`No ${TIME_SERIES_LABEL_INLINE} match the current filters.`}</EmptyHint>
            )}

            {!isLoadingLinked && filteredAssets.length > 0 && (
              <ListCard>
                <BulkSelectHeader
                  selectedCount={selectedLinkedCount}
                  selectableCount={selectableLinkedCount}
                  allSelected={allLinkedSelected}
                  isFiltered={isFiltered}
                  itemNoun={`linked ${TIME_SERIES_LABEL_INLINE}`}
                  onSelectAll={() => selectAllLinked(filteredAssets)}
                  onDeselectAll={() => deselectAllLinked(filteredAssets)}
                />
                <ListRows>
                  {filteredAssets.map((asset) => (
                    <AssetGroup
                      key={asset.shapeId}
                      asset={asset}
                      isOpen={isGroupOpen(asset.shapeId)}
                      isFiltered={isFiltered}
                      onToggleOpen={() => toggleExpanded(asset.shapeId)}
                      isSelected={isSelected}
                      isOnCanvas={isOnCanvas}
                      onToggle={toggleItem}
                      onSelectAll={() =>
                        selectAllForAsset(
                          asset.shapeId,
                          asset.timeseries.filter((ts) => !isOnCanvas(ts))
                        )
                      }
                      onDeselectAll={() => deselectAllForAsset(asset.shapeId, asset.timeseries)}
                    />
                  ))}
                </ListRows>
              </ListCard>
            )}
          </div>
        </SectionBlock>

        {(isLoadingUnlinked || unlinkedTimeseries.length > 0) && (
          <SectionBlock>
            <SectionHeading
              title="Unlinked"
              meta={unlinkedSummaryMeta}
              info={UNLINKED_SECTION_HELP}
              infoLabel="About unlinked time series"
            />

            <div data-testid="populate-unlinked-section-body">
              {!isLoadingUnlinked &&
                filteredUnlinked.length === 0 &&
                unlinkedTimeseries.length > 0 && (
                  <EmptyHint>{`No unlinked ${TIME_SERIES_LABEL_INLINE} match the current filters.`}</EmptyHint>
                )}

              {!isLoadingUnlinked && filteredUnlinked.length > 0 && (
                <ListCard>
                  <BulkSelectHeader
                    selectedCount={selectedUnlinkedCount}
                    selectableCount={selectableUnlinked.length}
                    allSelected={allUnlinkedSelected}
                    isFiltered={isFiltered}
                    itemNoun={`unlinked ${TIME_SERIES_LABEL_INLINE}`}
                    onSelectAll={() => selectAllUnlinked(selectableUnlinked)}
                    onDeselectAll={() => deselectAllUnlinked(filteredUnlinked)}
                  />
                  <ListRows>
                    {filteredUnlinked.map((ts) => (
                      <TimeSeriesRow
                        key={ts.externalId}
                        shapeId={UNLINKED_POPULATE_SHAPE_ID}
                        ts={ts}
                        isSelected={isSelected}
                        isOnCanvas={isOnCanvas}
                        onToggle={toggleItem}
                      />
                    ))}
                  </ListRows>
                </ListCard>
              )}
            </div>
          </SectionBlock>
        )}
      </ModalInner>
    </Modal>
  );
}

function TimeSeriesRow({
  shapeId,
  ts,
  indented = false,
  isSelected,
  isOnCanvas,
  onToggle,
}: {
  shapeId: string;
  ts: CogniteTimeSeriesInstance;
  indented?: boolean;
  isSelected: (shapeId: string, tsExternalId: string) => boolean;
  isOnCanvas: (ts: CogniteTimeSeriesInstance) => boolean;
  onToggle: (shapeId: string, tsExternalId: string, ts?: CogniteTimeSeriesInstance) => void;
}) {
  const alreadyAdded = isOnCanvas(ts);
  const checked = isSelected(shapeId, ts.externalId);
  const label = ts.name ?? ts.externalId;
  const unitLabel = resolveTimeSeriesUnitLabel(ts, useUnitCatalog());

  return (
    <ItemRow $checked={checked} $disabled={alreadyAdded} $indented={indented}>
      <ItemLabel $disabled={alreadyAdded}>
        <Checkbox
          checked={checked}
          disabled={alreadyAdded}
          onChange={() => !alreadyAdded && onToggle(shapeId, ts.externalId, ts)}
        />
        <ItemText>
          <ItemTitle>{label}</ItemTitle>
          {ts.description ? (
            <ItemDescription title={ts.description}>{ts.description}</ItemDescription>
          ) : null}
        </ItemText>
      </ItemLabel>
      {alreadyAdded ? (
        <ItemTrailing>Already on blueprint</ItemTrailing>
      ) : unitLabel ? (
        <ItemTrailing>{unitLabel}</ItemTrailing>
      ) : null}
    </ItemRow>
  );
}

function AssetGroup({
  asset,
  isOpen,
  isFiltered,
  onToggleOpen,
  isSelected,
  isOnCanvas,
  onToggle,
  onSelectAll,
  onDeselectAll,
}: {
  asset: AssetWithTimeSeries;
  isOpen: boolean;
  isFiltered: boolean;
  onToggleOpen: () => void;
  isSelected: (shapeId: string, tsExternalId: string) => boolean;
  isOnCanvas: (ts: CogniteTimeSeriesInstance) => boolean;
  onToggle: (shapeId: string, tsExternalId: string, ts?: CogniteTimeSeriesInstance) => void;
  onSelectAll: () => void;
  onDeselectAll: () => void;
}) {
  const selectableTs = asset.timeseries.filter((ts) => !isOnCanvas(ts));
  const selectedInGroup = selectableTs.filter((ts) =>
    isSelected(asset.shapeId, ts.externalId)
  ).length;
  const allSelected = selectableTs.length > 0 && selectedInGroup === selectableTs.length;

  return (
    <>
      <GroupRow $expanded={isOpen} onClick={onToggleOpen}>
        <Button
          type="ghost"
          size="small"
          icon={isOpen ? "ChevronDown" : "ChevronRight"}
          aria-label={isOpen ? "Collapse asset" : "Expand asset"}
          aria-expanded={isOpen}
          onClick={(e) => {
            e.stopPropagation();
            onToggleOpen();
          }}
        />
        <GroupTitle>
          <GroupIcon>
            <Icon type="Assets" />
          </GroupIcon>
          <GroupName title={asset.assetName}>{asset.assetName}</GroupName>
        </GroupTitle>
        <GroupActions>
          <MetaSmall>
            {selectedInGroup}/{selectableTs.length}
          </MetaSmall>
          <BulkSelectToggle
            selectableCount={selectableTs.length}
            allSelected={allSelected}
            isFiltered={isFiltered}
            itemNoun={`${TIME_SERIES_LABEL_INLINE} on ${asset.assetName}`}
            onSelectAll={onSelectAll}
            onDeselectAll={onDeselectAll}
            stopPropagation
          />
        </GroupActions>
      </GroupRow>

      {isOpen &&
        asset.timeseries.map((ts) => (
          <TimeSeriesRow
            key={ts.externalId}
            shapeId={asset.shapeId}
            ts={ts}
            indented
            isSelected={isSelected}
            isOnCanvas={isOnCanvas}
            onToggle={onToggle}
          />
        ))}
    </>
  );
}
