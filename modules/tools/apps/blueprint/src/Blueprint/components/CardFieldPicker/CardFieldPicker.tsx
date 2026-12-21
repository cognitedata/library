import { Button } from "@cognite/cogs.js";
import type React from "react";
import type { ReactNode } from "react";
import { useId, useMemo, useRef, useState } from "react";

import { customizeButton } from "@/Blueprint/Blueprint/shape-actions";
import {
  Checkbox,
  EmptyHint,
  SearchInput,
} from "@/Blueprint/components/SelectionList/selectionListStyles";
import { labelForCardFieldKey } from "@/Blueprint/utils/card-field-display";
import { type CardFieldGroup, filterCardFieldGroups } from "@/Blueprint/utils/card-field-groups";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useDismissOnEscape } from "@/utils/blocking-surfaces";

export type CardFieldPickerProps = {
  title?: string;
  /** What the choices change, e.g. "Asset card · Asset". Shown under the title. */
  subject?: string;
  /** One short line on what ticking a field does and where it applies. */
  description?: string;
  searchPlaceholder?: string;
  /** Flat list of field keys; ignored when `groups` is set. */
  availableKeys?: string[];
  /** Fields in titled groups; a group with no field matching the search is hidden. */
  groups?: CardFieldGroup[];
  visibleKeys: string[];
  onToggle: (key: string) => void;
  onClose: () => void;
  labelForKey?: (key: string) => string;
  /** Why a field can't be toggled right now (e.g. the last visible column); none = enabled. */
  disabledReasonForKey?: (key: string) => string | undefined;
  /** The card's fields could not be loaded; shows a notice, with Retry when `onRetry` is set. */
  error?: boolean;
  onRetry?: () => void;
  /** Shown above the fields (the card's Customize panel puts "On the tag" here). */
  topSection?: ReactNode;
  /** Heading over the fields part, when the panel holds more than fields ("Card fields"). */
  fieldsHeading?: string;
};

export const NO_MATCHING_FIELDS_REASON = "No fields match your search";

export const CardFieldPicker: React.FC<CardFieldPickerProps> = ({
  title = "Visible fields",
  subject,
  description,
  searchPlaceholder = "Search fields...",
  availableKeys = [],
  groups,
  visibleKeys,
  onToggle,
  onClose,
  labelForKey,
  disabledReasonForKey,
  error = false,
  onRetry,
  topSection,
  fieldsHeading,
}) => {
  // Escape closes the picker only, never the card under it.
  useDismissOnEscape(onClose);
  const [searchText, setSearchText] = useState("");
  const [chosenTab, setChosenTab] = useState<string | null>(null);
  const groupIdPrefix = useId();

  const allGroups = useMemo<CardFieldGroup[]>(
    () =>
      groups ?? [
        {
          title: "",
          options: availableKeys.map((key) => ({
            key,
            label: (labelForKey ?? labelForCardFieldKey)(key),
            title: key,
            identifier: key,
          })),
        },
      ],
    [groups, availableKeys, labelForKey]
  );

  const filteredGroups = useMemo(
    () => filterCardFieldGroups(allGroups, searchText),
    [allGroups, searchText]
  );

  const hasAnyOption = allGroups.some((group) => group.options.length > 0);
  // The tabs are the groups that have fields at all, searching or not: a search never adds,
  // removes or resizes a tab (a group without a match is disabled instead), so nothing moves.
  const tabGroups = allGroups.filter((group) => group.options.length > 0);
  const showTabs = tabGroups.length > 1 && tabGroups.every((group) => group.title);
  const matchesByTitle = new Map(filteredGroups.map((group) => [group.title, group]));
  // The chosen tab stays put until a search leaves it empty; then the first tab with matches is
  // shown, and clearing the search goes back to the chosen one.
  const activeGroup = matchesByTitle.get(chosenTab ?? "") ?? filteredGroups[0];
  const visibleGroups = showTabs ? (activeGroup ? [activeGroup] : []) : filteredGroups;
  const tabRefs = useRef(new Map<string, HTMLButtonElement>());

  const selectableTitles = tabGroups
    .map((group) => group.title)
    .filter((title) => matchesByTitle.has(title));
  const onTabKeyDown = (event: React.KeyboardEvent<HTMLDivElement>) => {
    const current = selectableTitles.indexOf(activeGroup?.title ?? "");
    const last = selectableTitles.length - 1;
    const next =
      event.key === "ArrowRight"
        ? current >= last
          ? 0
          : current + 1
        : event.key === "ArrowLeft"
          ? current <= 0
            ? last
            : current - 1
          : event.key === "Home"
            ? 0
            : event.key === "End"
              ? last
              : -1;
    if (next < 0 || last < 0) return;
    // Arrow keys move between tabs here; they never reach the canvas (which would nudge shapes).
    event.preventDefault();
    event.stopPropagation();
    const title = selectableTitles[next];
    setChosenTab(title);
    tabRefs.current.get(title)?.focus();
  };

  return (
    <div className="flex max-h-[360px] flex-col border-b border-gray-200 bg-gray-50 px-4 py-3">
      <div className="mb-2 flex items-center justify-between">
        <div className="flex min-w-0 flex-col gap-0.5">
          <div className="text-xs font-semibold text-gray-700">{title}</div>
          {subject ? (
            <div className="truncate text-[13px] font-semibold text-[var(--cogs-text-primary)]">
              {subject}
            </div>
          ) : null}
        </div>
        <Button type="ghost" size="small" onClick={onClose} title="Close" aria-label="Close">
          ✕
        </Button>
      </div>
      {topSection != null ? (
        <div
          className="mb-3 flex-none border-b border-gray-200 pb-3 empty:hidden"
          data-testid="card-field-picker-top-section"
        >
          {topSection}
        </div>
      ) : null}
      {fieldsHeading ? (
        <h4 className="m-0 text-xs font-semibold uppercase tracking-wide text-gray-500">
          {fieldsHeading}
        </h4>
      ) : null}
      {description ? (
        <div className="mb-2 text-xs leading-[1.4] text-gray-500">{description}</div>
      ) : null}
      <SearchInput
        $compact
        className="mb-2 flex-none"
        autoFocus
        placeholder={searchPlaceholder}
        aria-label={searchPlaceholder}
        value={searchText}
        onChange={(e) => setSearchText(e.target.value)}
      />
      {showTabs ? (
        <div
          className="mb-2 flex flex-none gap-0.5 rounded-md bg-[#eceef1] p-0.5"
          role="tablist"
          aria-label="Field groups"
          onKeyDown={onTabKeyDown}
        >
          {tabGroups.map((group) => {
            const hasMatch = matchesByTitle.has(group.title);
            const selected = group.title === activeGroup?.title;
            return (
              <DisabledReasonTooltip
                key={group.title}
                reason={hasMatch ? undefined : NO_MATCHING_FIELDS_REASON}
                alwaysRenderWrapper
                className="flex min-w-0 flex-auto"
              >
                <button
                  ref={(element) => {
                    if (element) tabRefs.current.set(group.title, element);
                    else tabRefs.current.delete(group.title);
                  }}
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  tabIndex={selected ? 0 : -1}
                  disabled={!hasMatch}
                  onClick={() => setChosenTab(group.title)}
                  className="w-full flex-auto whitespace-nowrap rounded border-0 bg-transparent px-2 py-1 text-xs font-medium leading-4 text-gray-600 enabled:cursor-pointer enabled:hover:text-gray-900 aria-selected:bg-white aria-selected:text-gray-900 aria-selected:shadow-[0_1px_2px_rgb(0_0_0/0.08)] disabled:text-gray-400 focus-visible:outline-2 focus-visible:outline-[#4078f0] focus-visible:-outline-offset-2"
                >
                  {group.title}
                </button>
              </DisabledReasonTooltip>
            );
          })}
        </div>
      ) : null}
      <div className="flex min-h-0 flex-1 flex-col gap-1.5 overflow-y-auto">
        {error ? (
          <div
            className="flex items-center justify-between gap-2 py-1 text-xs text-red-700"
            role="alert"
          >
            <span>Couldn't load fields</span>
            {onRetry ? (
              <Button type="ghost" size="small" onClick={onRetry}>
                Retry
              </Button>
            ) : null}
          </div>
        ) : null}
        {!hasAnyOption ? (
          error ? null : (
            <EmptyHint className="py-2 text-xs">No fields available</EmptyHint>
          )
        ) : filteredGroups.length === 0 ? (
          <EmptyHint className="py-2 text-xs">No fields match your search</EmptyHint>
        ) : (
          visibleGroups.map((group, index) => {
            const titleId = `${groupIdPrefix}-${index}`;
            return (
              <div
                key={group.title}
                className="flex flex-col gap-1.5 [&+&]:mt-1.5"
                role={group.title ? "group" : undefined}
                aria-labelledby={group.title && !showTabs ? titleId : undefined}
                aria-label={group.title && showTabs ? group.title : undefined}
              >
                {group.title && !showTabs ? (
                  <div
                    id={titleId}
                    className="text-[11px] font-semibold uppercase tracking-wider text-gray-500"
                  >
                    {group.title}
                  </div>
                ) : null}
                {group.options.map((option) => {
                  const disabledReason = disabledReasonForKey?.(option.key);
                  const checkboxId = `${groupIdPrefix}-${option.key}`;
                  return (
                    <label
                      key={option.key}
                      htmlFor={checkboxId}
                      className={`flex min-h-[28px] items-center gap-2 overflow-hidden whitespace-nowrap text-xs [&>span]:min-w-0 [&>span]:truncate ${
                        disabledReason
                          ? "cursor-default text-gray-400"
                          : "cursor-pointer text-gray-700"
                      }`}
                    >
                      <DisabledReasonTooltip reason={disabledReason}>
                        <Checkbox
                          id={checkboxId}
                          checked={visibleKeys.includes(option.key)}
                          disabled={Boolean(disabledReason)}
                          onChange={() => onToggle(option.key)}
                        />
                      </DisabledReasonTooltip>
                      <span title={option.title ?? option.label}>{option.label}</span>
                    </label>
                  );
                })}
              </div>
            );
          })
        )}
      </div>
    </div>
  );
};

export type CardFieldPickerToggleProps = {
  onClick: () => void;
  title?: string;
};

export const CardFieldPickerToggle: React.FC<CardFieldPickerToggleProps> = ({
  onClick,
  title = "Choose visible fields",
}) => (
  <Button type="ghost" size="small" onClick={onClick} title={title} aria-label={title}>
    ⚙
  </Button>
);

export type CardHeaderActionsApi = {
  /** Toggles the card's field picker (referentially stable). */
  onChooseFields: () => void;
};

/** What a card takes for its header: ready-made actions, or a function given the picker opener. */
export type CardHeaderActionsProp = ReactNode | ((api: CardHeaderActionsApi) => ReactNode);

/**
 * The card header's actions. Without caller actions the header shows just the Customize gear; the
 * blueprint's cards pass the full icon row, whose Customize slot opens the same panel.
 */
export const CardHeaderActionsSlot: React.FC<{
  headerActions?: CardHeaderActionsProp;
  onChooseFields: () => void;
}> = ({ headerActions, onChooseFields }) => {
  const content =
    typeof headerActions === "function" ? headerActions({ onChooseFields }) : headerActions;
  return <>{content ?? customizeButton({ onClick: onChooseFields })}</>;
};
