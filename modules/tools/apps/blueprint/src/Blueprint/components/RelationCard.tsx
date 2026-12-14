import {
  CardFieldPicker,
  CardFieldPickerToggle,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import { CARD_NATIVE_SELECT_PROPS } from "@/Blueprint/components/cardNativeSelect";
import { useCardFieldPreferences } from "@/Blueprint/hooks/useCardFieldPreferences";
import { EMPTY_CARD_FIELD_VALUE, formatCardFieldValue } from "@/Blueprint/utils/card-field-display";
import {
  buildLegacyRelationCardColumnStorageKey,
  buildRelationCardColumnStorageKey,
  safeLocalStorageSetItem,
} from "@/Blueprint/utils/card-field-storage";
import { sortInstanceRows } from "@/Blueprint/utils/list-order";
import { resolveRelationDisplayColumns } from "@/Blueprint/utils/relation-card-columns";
import type { DmsInstance } from "@/Blueprint/utils/relation-query";
import { generateDmsInstanceSearchUrl } from "@/utils/fusionUrl";
import { LAYERS } from "@/utils/layers";
import { Button, Input } from "@cognite/cogs.js";
import { IconExternalLink } from "@tabler/icons-react";
import type React from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import styled from "styled-components";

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

const CardContainer = styled.div<{ $x: number; $y: number }>`
  position: fixed;
  left: ${(props) => props.$x}px;
  top: ${(props) => props.$y}px;
  width: ${CARD_WIDTH_PX}px;
  max-height: ${CARD_MAX_HEIGHT_PX}px;
  background: white;
  border: 1px solid #e5e7eb;
  border-radius: 8px;
  box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
  display: flex;
  flex-direction: column;
  z-index: ${LAYERS.card};
  outline: none;
  -webkit-user-select: text;
  user-select: text;
`;

const CardHeader = styled.div`
  padding: 16px;
  border-bottom: 1px solid #e5e7eb;
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  gap: 12px;
  cursor: grab;
  touch-action: none;
  -webkit-user-select: none;
  user-select: none;

  &:active {
    cursor: grabbing;
  }
`;

const CardHeaderText = styled.div`
  flex: 1;
  min-width: 0;
`;

const CardAssetName = styled.h3.attrs<{ "data-card-title"?: string }>({ "data-card-title": "" })`
  margin: 0;
  -webkit-user-select: text;
  user-select: text;
  cursor: text;
  font-size: 18px;
  font-weight: 600;
  color: #111827;
  line-height: 1.3;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
`;

const CardRelationMeta = styled.div.attrs<{ "data-card-title"?: string }>({
  "data-card-title": "",
})`
  margin-top: 4px;
  -webkit-user-select: text;
  user-select: text;
  cursor: text;
  font-size: 13px;
  color: #6b7280;
  line-height: 1.4;
`;

const CardRelationType = styled.span`
  font-weight: 500;
  color: #374151;
`;

const CardBody = styled.div`
  flex: 1;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  min-height: 0;
`;

const CardBodySearch = styled.div`
  flex-shrink: 0;
  padding: 12px 12px 0;
`;

const TableScrollArea = styled.div`
  flex: 1;
  overflow-y: auto;
  min-height: 0;
  padding: 0 12px 12px;
`;

const CardFooter = styled.div`
  padding: 12px 16px;
  border-top: 1px solid #e5e7eb;
  background: #f9fafb;
  display: flex;
  gap: 8px;
`;

const SearchInput = styled(Input)`
  margin-bottom: 12px;
`;

const ResizeHandle = styled.div`
  position: absolute;
  right: 0;
  top: 0;
  width: 4px;
  height: 100%;
  cursor: col-resize;
  background: transparent;

  &:hover {
    background: #3b82f6;
  }
`;

const LinkIconCell = styled.div`
  width: 32px;
  flex: none;
  display: flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  color: #0066cc;

  &:hover {
    color: #0052a3;
    background-color: #f0f7ff;
    border-radius: 4px;
  }
`;

const DataTable = styled.div`
  border-collapse: collapse;
  width: 100%;
  font-size: 12px;

  .row {
    display: flex;
    border-bottom: 1px solid #e5e7eb;
    padding: 8px 0;

    &:hover {
      background-color: #f9fafb;
    }

    &.highlighted {
      background-color: #fee2e2;
    }
  }

  .cell {
    flex: 1;
    padding: 4px 8px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;

    &.empty {
      color: var(--cogs-text-tertiary);
    }
  }

  .header-row {
    font-weight: 600;
    background-color: #f3f4f6;
    position: sticky;
    top: 0;
    z-index: 2;
    margin-top: -1px;
    border-bottom: 1px solid #e5e7eb;

    .cell {
      background-color: #f3f4f6;
    }
  }
`;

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
        : buildLegacyRelationCardColumnStorageKey(viewName),
    [relationView, viewName]
  );
  const legacyColumnStorageKeys = useMemo(
    () => (relationView ? [buildLegacyRelationCardColumnStorageKey(viewName)] : []),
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
    legacyStorageKeys: legacyColumnStorageKeys,
    defaultFields: resolvedDefaultColumns,
    availableKeys: availableColumns,
    availableLoaded: availableColumns.length > 0,
    minVisibleProperties: 1,
    // The old column list never hid a default column; migrating must not hide one either.
    legacyListOptionalKeys: resolvedDefaultColumns,
  });
  const [resizingColumn, setResizingColumn] = useState<string | null>(null);
  const [resizeStartX, setResizeStartX] = useState(0);
  const [position, setPosition] = useState(() =>
    clampRelationCardPosition(readStoredRelationCardPosition() ?? defaultRelationCardPosition())
  );

  const dragRef = useRef<{
    pointerId: number;
    startClientX: number;
    startClientY: number;
    startX: number;
    startY: number;
  } | null>(null);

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

  const onHeaderPointerDown = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      if (e.button !== 0) return;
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
    [position.x, position.y]
  );

  const onHeaderPointerMove = useCallback((e: React.PointerEvent<HTMLElement>) => {
    const d = dragRef.current;
    if (!d || e.pointerId !== d.pointerId) return;
    const next = clampRelationCardPosition({
      x: d.startX + (e.clientX - d.startClientX),
      y: d.startY + (e.clientY - d.startClientY),
    });
    setPosition(next);
  }, []);

  const onHeaderPointerEnd = useCallback(
    (e: React.PointerEvent<HTMLElement>) => {
      const d = dragRef.current;
      if (!d || e.pointerId !== d.pointerId) return;
      try {
        e.currentTarget.releasePointerCapture(e.pointerId);
      } catch {
        // already released
      }
      dragRef.current = null;
      setPosition((prev) => {
        const clamped = clampRelationCardPosition(prev);
        persistPosition(clamped);
        return clamped;
      });
    },
    [persistPosition]
  );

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
        className="cell"
        onClick={() => handleSort(col)}
        style={{
          cursor: "pointer",
          fontWeight: 600,
          flex: hasWidth ? undefined : flex,
          width: hasWidth ? `${width}px` : undefined,
          ...(hasWidth && { flex: "none" }),
          position: "relative",
          minWidth: "60px",
          border: "none",
          background: "transparent",
          textAlign: "left",
          font: "inherit",
          color: "inherit",
          padding: "4px 8px",
        }}
      >
        {col}
        {sortColumn === col && (
          <span style={{ marginLeft: "4px" }}>{sortAscending ? "↑" : "↓"}</span>
        )}
        <ResizeHandle onMouseDown={(e) => handleResizeStart(col, e)} />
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
        flex: hasWidth ? undefined : flex,
        width: hasWidth ? `${width}px` : undefined,
        ...(hasWidth && { flex: "none" }),
        minWidth: "60px",
      },
    };
  };

  return (
    <CardContainer
      $x={position.x}
      $y={position.y}
      onClick={(e) => e.stopPropagation()}
      {...CARD_NATIVE_SELECT_PROPS}
    >
      <CardHeader
        onPointerDown={onHeaderPointerDown}
        onPointerMove={onHeaderPointerMove}
        onPointerUp={onHeaderPointerEnd}
        onPointerCancel={onHeaderPointerEnd}
      >
        <CardHeaderText>
          <CardAssetName title={assetName}>{assetName ?? "Unknown asset"}</CardAssetName>
          <CardRelationMeta>
            <CardRelationType>{viewName}</CardRelationType>
            {" · "}
            {isLoading ? "…" : instances.length} {instances.length === 1 ? "item" : "items"}
          </CardRelationMeta>
        </CardHeaderText>
        <div style={{ display: "flex", alignItems: "center", gap: "8px", flexShrink: 0 }}>
          <CardFieldPickerToggle
            onClick={() => setShowColumnPicker(!showColumnPicker)}
            title="Toggle column picker"
          />
          <Button type="ghost" size="small" onClick={onClose} title="Close card">
            ✕
          </Button>
        </div>
      </CardHeader>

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

      <CardBody>
        <CardBodySearch>
          <SearchInput
            placeholder="Search..."
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
          />
        </CardBodySearch>

        <TableScrollArea>
          {isLoading ? (
            <div style={{ padding: "16px", textAlign: "center", color: "#999" }}>Loading...</div>
          ) : sortedInstances.length === 0 ? (
            <div style={{ padding: "16px", textAlign: "center", color: "#999" }}>
              No instances found
            </div>
          ) : (
            <DataTable>
              <div className="row header-row">
                {validColumns.map((col) => renderHeaderCell(col))}
                {relationView && <LinkIconCell style={{ backgroundColor: "#f3f4f6" }} />}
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
                          className={`cell ${isEmpty ? "empty" : ""}`}
                          style={style}
                          title={displayValue}
                        >
                          {displayValue}
                        </div>
                      );
                    })}
                    {relationView && (
                      <LinkIconCell onClick={() => handleOpenInFusion(inst)} title="Open in Search">
                        <IconExternalLink size={16} />
                      </LinkIconCell>
                    )}
                  </div>
                );
              })}
            </DataTable>
          )}
        </TableScrollArea>
      </CardBody>

      {sortedInstances.length > 0 && (
        <CardFooter>
          <span style={{ flex: 1, color: "#666", fontSize: "12px" }}>
            Showing {sortedInstances.length} of {instances.length} items
          </span>
        </CardFooter>
      )}
    </CardContainer>
  );
};
