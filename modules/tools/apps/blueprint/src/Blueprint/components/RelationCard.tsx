import {
  CardFieldPicker,
  CardFieldPickerToggle,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import { CARD_NATIVE_SELECT_PROPS } from "@/Blueprint/components/cardNativeSelect";
import { useCardDrag } from "@/Blueprint/components/cards/useCardDrag";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { EMPTY_CARD_FIELD_VALUE, formatCardFieldValue } from "@/Blueprint/utils/card-field-display";
import {
  buildRelationCardColumnStorageKey,
  safeLocalStorageSetItem,
} from "@/Blueprint/utils/card-field-storage";
import { sortInstanceRows } from "@/Blueprint/utils/list-order";
import { resolveRelationDisplayColumns } from "@/Blueprint/utils/relation-card-columns";
import type { DmsInstance } from "@/Blueprint/utils/relation-query";
import { generateDmsInstanceSearchUrl } from "@/utils/fusionUrl";
import { LAYER_CLASS } from "@/utils/layers";
import { Button, Input } from "@cognite/cogs.js";
import { IconExternalLink } from "@tabler/icons-react";
import type React from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

const RELATION_CARD_POSITION_KEY = "relation-card-position";
const CARD_WIDTH_PX = 640;
const CARD_MAX_HEIGHT_PX = 600;

function readStoredRelationCardPosition(): { x: number; y: number } | null {
  try {
    const raw = localStorage.getItem(RELATION_CARD_POSITION_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as { x?: unknown; y?: unknown };
    if (typeof parsed.x === "number" && typeof parsed.y === "number") {
      return { x: parsed.x, y: parsed.y };
    }
  } catch {
    // ignore invalid stored position
  }
  return null;
}

function defaultRelationCardPosition(): { x: number; y: number } {
  return { x: 24, y: 100 };
}

function clampRelationCardPosition(pos: { x: number; y: number }): { x: number; y: number } {
  const margin = 8;
  const maxX = Math.max(margin, window.innerWidth - CARD_WIDTH_PX - margin);
  const maxY = Math.max(margin, window.innerHeight - CARD_MAX_HEIGHT_PX - margin);
  return {
    x: Math.min(Math.max(margin, pos.x), maxX),
    y: Math.min(Math.max(margin, pos.y), maxY),
  };
}

const DATA_TABLE_CLASS =
  "w-full border-collapse text-xs [&_.row]:flex [&_.row]:border-b [&_.row]:border-gray-200 [&_.row]:py-2 [&_.row:hover]:bg-gray-50 [&_.row.highlighted]:bg-red-100 [&_.cell]:flex-1 [&_.cell]:truncate [&_.cell]:px-2 [&_.cell]:py-1 [&_.cell.empty]:text-[var(--cogs-text-tertiary)] [&_.header-row]:sticky [&_.header-row]:top-0 [&_.header-row]:z-[2] [&_.header-row]:-mt-px [&_.header-row]:border-b [&_.header-row]:border-gray-200 [&_.header-row]:bg-gray-100 [&_.header-row]:font-semibold [&_.header-row_.cell]:bg-gray-100";

const LINK_ICON_CELL_CLASS =
  "flex w-8 flex-none cursor-pointer items-center justify-center text-[#0066cc] hover:rounded hover:bg-[#f0f7ff] hover:text-[#0052a3]";

export type RelationCardProps = {
  viewName: string;
  assetName?: string;
  instances: DmsInstance[];
  displayColumns?: string[];
  highlightedExternalIds?: string[];
  isLoading?: boolean;
  onClose?: () => void;
  relationView?: { space: string; externalId: string; version: string };
};

/**
 * Helper to get consistent flex values for columns.
 * Fix 1: Used in both header and data rows to ensure alignment.
 */
const getColumnFlex = (col: string): number => {
  if (col === "description") return 3;
  return 1;
};

/**
 * RelationCard displays a list of related entities (e.g. work orders, notifications).
 * Shows filtered results with optional count and row highlighting.
 */
export const RelationCard: React.FC<RelationCardProps> = ({
  viewName,
  assetName,
  instances: instancesProp,
  displayColumns = ["externalId", "name", "description"],
  highlightedExternalIds = [],
  isLoading = false,
  onClose,
  relationView,
}) => {
  const instances = Array.isArray(instancesProp) ? instancesProp : [];
  const [searchText, setSearchText] = useState("");
  const [sortColumn, setSortColumn] = useState<string | null>(null);
  const [sortAscending, setSortAscending] = useState(true);
  const [columnWidths, setColumnWidths] = useState<Record<string, number>>({});
  // Columns of the loaded instances; the last ones are kept while a refetch has no instances, so
  // the table keeps its columns through the loading gap.
  const lastColumnsRef = useRef<string[]>([]);
  const availableColumns = useMemo(() => {
    if (instances.length === 0) return lastColumnsRef.current;
    const columnSet = new Set(["externalId"]);
    for (const inst of instances) {
      const props = inst.properties as Record<string, unknown> | undefined;
      if (props) for (const key of Object.keys(props)) columnSet.add(key);
    }
    const columns = Array.from(columnSet).sort();
    return columns.join("\0") === lastColumnsRef.current.join("\0")
      ? lastColumnsRef.current
      : columns;
  }, [instances]);
  lastColumnsRef.current = availableColumns;
  const resolvedDefaultColumns = useMemo(() => {
    if (availableColumns.length === 0) return displayColumns;
    const resolved = resolveRelationDisplayColumns(displayColumns, availableColumns);
    return resolved.length > 0 ? resolved : displayColumns;
  }, [displayColumns, availableColumns]);
  const columnStorageKey = useMemo(
    () =>
      relationView
        ? buildRelationCardColumnStorageKey(relationView)
        : `relation-card-columns:${viewName}`,
    [relationView, viewName]
  );
  const {
    visibleFields: visibleColumns,
    toggleField: handleColumnToggle,
    isToggleBlocked: columnToggleBlockedReason,
    showPicker: showColumnPicker,
    setShowPicker: setShowColumnPicker,
  } = useCardFieldPreferences({
    storageKey: columnStorageKey,
    defaultFields: resolvedDefaultColumns,
    availableKeys: availableColumns,
    availableLoaded: availableColumns.length > 0,
    minVisibleProperties: 1,
  });
  const [resizingColumn, setResizingColumn] = useState<string | null>(null);
  const [resizeStartX, setResizeStartX] = useState(0);
  const [position, setPosition] = useState(() =>
    clampRelationCardPosition(readStoredRelationCardPosition() ?? defaultRelationCardPosition())
  );

  useEffect(() => {
    const handleResize = () => {
      setPosition((prev) => clampRelationCardPosition(prev));
    };
    window.addEventListener("resize", handleResize);
    return () => window.removeEventListener("resize", handleResize);
  }, []);

  const persistPosition = useCallback((pos: { x: number; y: number }) => {
    safeLocalStorageSetItem(RELATION_CARD_POSITION_KEY, JSON.stringify(pos));
  }, []);

  const handleDragMove = useCallback((next: { x: number; y: number }) => {
    setPosition(clampRelationCardPosition(next));
  }, []);

  const handleDragEnd = useCallback(() => {
    setPosition((prev) => {
      const clamped = clampRelationCardPosition(prev);
      persistPosition(clamped);
      return clamped;
    });
  }, [persistPosition]);

  const dragHandlers = useCardDrag({
    position,
    onMove: handleDragMove,
    onEnd: handleDragEnd,
  });

  // Properties live under inst.properties (flattened by extractInstanceProps);
  // top-level fields like externalId/space/version are on inst directly.
  const getColValue = (inst: DmsInstance, col: string): unknown => {
    const props = inst.properties as Record<string, unknown> | undefined;
    if (props && col in props) return props[col];
    return inst[col as keyof typeof inst];
  };

  // Filter instances by search text over the cells as shown
  const filteredInstances = useMemo(() => {
    if (!searchText.trim()) return instances;
    const lowerSearch = searchText.toLowerCase();
    return instances.filter((inst) =>
      visibleColumns.some((col) =>
        formatCardFieldValue(getColValue(inst, col))?.toLowerCase().includes(lowerSearch)
      )
    );
  }, [instances, searchText, visibleColumns]);

  // Numbers by value, everything else by the text shown; equal values (and an unsorted table)
  // fall back to the instance id, so rows never reshuffle.
  const sortedInstances = useMemo(() => {
    if (!sortColumn) return sortInstanceRows(filteredInstances);
    return sortInstanceRows(filteredInstances, (a, b) => {
      const aRaw = getColValue(a, sortColumn);
      const bRaw = getColValue(b, sortColumn);
      const cmp =
        typeof aRaw === "number" && typeof bRaw === "number"
          ? aRaw - bRaw
          : (formatCardFieldValue(aRaw) ?? "").localeCompare(
              formatCardFieldValue(bRaw) ?? "",
              undefined,
              { numeric: true }
            );
      return sortAscending ? cmp : -cmp;
    });
  }, [filteredInstances, sortColumn, sortAscending]);

  const handleSort = (column: string) => {
    if (sortColumn === column) {
      setSortAscending(!sortAscending);
    } else {
      setSortColumn(column);
      setSortAscending(true);
    }
  };

  // Handle column resize
  const handleResizeStart = (col: string, e: React.MouseEvent) => {
    e.preventDefault();
    e.stopPropagation();
    setResizingColumn(col);
    setResizeStartX(e.clientX);
  };

  const handleOpenInFusion = (inst: DmsInstance) => {
    if (!relationView) return;
    const url = generateDmsInstanceSearchUrl(
      inst.externalId as string,
      inst.space as string,
      relationView.space,
      relationView.version,
      relationView.externalId
    );
    window.open(url, "_blank", "noopener,noreferrer");
  };

  // Handle mouse move for column resizing
  useEffect(() => {
    if (!resizingColumn) return;

    const handleMouseMove = (e: MouseEvent) => {
      const delta = e.clientX - resizeStartX;
      setColumnWidths((prev) => ({
        ...prev,
        [resizingColumn]: Math.max(60, (prev[resizingColumn] || 100) + delta),
      }));
      setResizeStartX(e.clientX);
    };

    const handleMouseUp = () => {
      setResizingColumn(null);
    };

    document.addEventListener("mousemove", handleMouseMove);
    document.addEventListener("mouseup", handleMouseUp);

    return () => {
      document.removeEventListener("mousemove", handleMouseMove);
      document.removeEventListener("mouseup", handleMouseUp);
    };
  }, [resizingColumn, resizeStartX]);

  const validColumns = visibleColumns.filter((col) => col);

  // Render column cell with optional resize handle
  const renderHeaderCell = (col: string) => {
    const hasWidth = col in columnWidths;
    const width = columnWidths[col];
    const flex = getColumnFlex(col);

    return (
      <button
        key={col}
        type="button"
        className="cell relative min-w-[60px] cursor-pointer border-0 bg-transparent px-2 py-1 text-left font-[inherit] font-semibold text-inherit"
        onClick={() => handleSort(col)}
        style={{
          flex: hasWidth ? "none" : flex,
          width: hasWidth ? `${width}px` : undefined,
        }}
      >
        {col}
        {sortColumn === col && <span className="ml-1">{sortAscending ? "↑" : "↓"}</span>}
        <div
          className="absolute top-0 right-0 h-full w-1 cursor-col-resize bg-transparent hover:bg-blue-500"
          onMouseDown={(e) => handleResizeStart(col, e)}
        />
      </button>
    );
  };

  const renderDataCell = (col: string, value: unknown) => {
    const formatted = formatCardFieldValue(value);
    const isEmpty = formatted === undefined;
    const displayValue = formatted ?? EMPTY_CARD_FIELD_VALUE;
    const hasWidth = col in columnWidths;
    const width = columnWidths[col];
    const flex = getColumnFlex(col);

    return {
      displayValue,
      isEmpty,
      style: {
        flex: hasWidth ? "none" : flex,
        width: hasWidth ? `${width}px` : undefined,
      },
    };
  };

  return (
    <div
      className={`fixed flex flex-col rounded-lg border border-gray-200 bg-white shadow-[0_4px_12px_rgba(0,0,0,0.15)] outline-none select-text ${LAYER_CLASS.card}`}
      style={{
        left: position.x,
        top: position.y,
        width: CARD_WIDTH_PX,
        maxHeight: CARD_MAX_HEIGHT_PX,
      }}
      onClick={(e) => e.stopPropagation()}
      {...CARD_NATIVE_SELECT_PROPS}
    >
      <div
        className="flex cursor-grab touch-none items-start justify-between gap-3 border-b border-gray-200 p-4 select-none active:cursor-grabbing"
        {...dragHandlers}
      >
        <div className="min-w-0 flex-1">
          <h3
            data-card-title=""
            className="m-0 cursor-text truncate text-lg font-semibold leading-[1.3] text-gray-900 select-text"
            title={assetName}
          >
            {assetName ?? "Unknown asset"}
          </h3>
          <div
            data-card-title=""
            className="mt-1 cursor-text text-[13px] leading-[1.4] text-gray-500 select-text"
          >
            <span className="font-medium text-gray-700">{viewName}</span>
            {" · "}
            {isLoading ? "…" : instances.length} {instances.length === 1 ? "item" : "items"}
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          <CardFieldPickerToggle
            onClick={() => setShowColumnPicker(!showColumnPicker)}
            title="Toggle column picker"
          />
          <Button type="ghost" size="small" onClick={onClose} title="Close card">
            ✕
          </Button>
        </div>
      </div>

      {showColumnPicker && (
        <CardFieldPicker
          title="Visible Columns"
          subject={`Relation card · ${viewName}`}
          description="Choose which columns the table shows. Applies to every relation card for this view."
          searchPlaceholder="Search columns..."
          availableKeys={availableColumns}
          visibleKeys={visibleColumns}
          onToggle={handleColumnToggle}
          onClose={() => setShowColumnPicker(false)}
          labelForKey={(key) => key}
          disabledReasonForKey={columnToggleBlockedReason}
        />
      )}

      <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
        <div className="shrink-0 px-3 pt-3 pb-0">
          <Input
            className="mb-3"
            placeholder="Search..."
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
          />
        </div>

        <div className="min-h-0 flex-1 overflow-y-auto px-3 pb-3">
          {isLoading ? (
            <div className="p-4 text-center text-[#999]">Loading...</div>
          ) : sortedInstances.length === 0 ? (
            <div className="p-4 text-center text-[#999]">No instances found</div>
          ) : (
            <div className={DATA_TABLE_CLASS}>
              <div className="row header-row">
                {validColumns.map((col) => renderHeaderCell(col))}
                {relationView && <div className={`${LINK_ICON_CELL_CLASS} bg-gray-100`} />}
              </div>

              {sortedInstances.map((inst, idx) => {
                const isHighlighted = highlightedExternalIds?.includes(String(inst.externalId));
                return (
                  <div
                    key={`${inst.externalId}-${idx}`}
                    className={`row ${isHighlighted ? "highlighted" : ""}`}
                  >
                    {validColumns.map((col) => {
                      const value = getColValue(inst, col);
                      const { displayValue, isEmpty, style } = renderDataCell(col, value);
                      return (
                        <div
                          key={`${String(inst.externalId)}-${col}`}
                          className={`cell min-w-[60px] ${isEmpty ? "empty" : ""}`}
                          style={style}
                          title={displayValue}
                        >
                          {displayValue}
                        </div>
                      );
                    })}
                    {relationView && (
                      <button
                        type="button"
                        className={`${LINK_ICON_CELL_CLASS} border-0 bg-transparent p-0`}
                        onClick={() => handleOpenInFusion(inst)}
                        title="Open in Search"
                      >
                        <IconExternalLink size={16} />
                      </button>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {sortedInstances.length > 0 && (
        <div className="flex gap-2 border-t border-gray-200 bg-gray-50 px-4 py-3">
          <span className="flex-1 text-xs text-[#666]">
            Showing {sortedInstances.length} of {instances.length} items
          </span>
        </div>
      )}
    </div>
  );
};
