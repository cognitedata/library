import { LinkButton, ListHeader, MetaSmall } from "./selectionListStyles";

/** Visible text for a bulk select toggle; "shown" wording when a search or filter narrows the list. */
export function bulkSelectLabel(allSelected: boolean, isFiltered: boolean, count: number): string {
  if (allSelected) return isFiltered ? `Deselect ${count} shown` : "Deselect all";
  return isFiltered ? `Select ${count} shown` : "Select all";
}

/** Accessible name that says what the toggle acts on, e.g. "Select all linked time series". */
export function bulkSelectAriaLabel(
  allSelected: boolean,
  isFiltered: boolean,
  count: number,
  itemNoun: string
): string {
  const verb = allSelected ? "Deselect" : "Select";
  return isFiltered ? `${verb} ${count} shown ${itemNoun}` : `${verb} all ${itemNoun}`;
}

export type BulkSelectToggleProps = {
  selectableCount: number;
  allSelected: boolean;
  isFiltered?: boolean;
  itemNoun: string;
  onSelectAll: () => void;
  onDeselectAll: () => void;
  stopPropagation?: boolean;
};

export function BulkSelectToggle({
  selectableCount,
  allSelected,
  isFiltered = false,
  itemNoun,
  onSelectAll,
  onDeselectAll,
  stopPropagation = false,
}: BulkSelectToggleProps) {
  return (
    <LinkButton
      type="button"
      disabled={selectableCount === 0}
      aria-label={bulkSelectAriaLabel(allSelected, isFiltered, selectableCount, itemNoun)}
      onClick={(e) => {
        if (stopPropagation) e.stopPropagation();
        if (allSelected) onDeselectAll();
        else onSelectAll();
      }}
    >
      {bulkSelectLabel(allSelected, isFiltered, selectableCount)}
    </LinkButton>
  );
}

export type BulkSelectHeaderProps = Omit<BulkSelectToggleProps, "stopPropagation"> & {
  selectedCount: number;
  /** Appended to the count, e.g. "kept" renders "2/3 kept". */
  countSuffix?: string;
};

/** Section header of a ListCard: selected/selectable count and a Select all / Deselect all toggle. */
export function BulkSelectHeader({ selectedCount, countSuffix, ...toggle }: BulkSelectHeaderProps) {
  return (
    <ListHeader>
      <MetaSmall>
        {selectedCount}/{toggle.selectableCount}
        {countSuffix ? ` ${countSuffix}` : ""}
      </MetaSmall>
      <BulkSelectToggle {...toggle} />
    </ListHeader>
  );
}
