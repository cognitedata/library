import {
  type MatchRank,
  type SearchableFields,
  type UsageGroup,
  dedupeInstances,
  instanceKey,
  matchRank,
  matchesQueryLocally,
  orderMatches,
} from "@/Blueprint/ResourceAutoComplete/link-search-order";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { getLimits } from "@/app-config";
import { useAppConfig } from "@/contexts/AppConfigContext";
import {
  cdmAssetToLegacy,
  cdmTimeSeriesToLegacy,
  retrieveAssets,
  retrieveTimeSeries,
  searchAssets,
  searchTimeSeries,
} from "@/utils/cdf/cdm-helpers";
import { LAYERS } from "@/utils/layers";
import { createLogger } from "@/utils/logger";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import { Icon } from "@cognite/cogs.js";
import type { Asset, Timeseries } from "@cognite/sdk";
import debounce from "lodash/debounce";
import type { FC } from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import styled from "styled-components";

const log = createLogger("ResourceAutoComplete");

const DropdownWrapper = styled.div`
  width: 100%;
  position: relative;
`;

const SearchInput = styled.input`
  width: 100%;
  padding: 8px 12px 8px 36px;
  border: 1px solid #ccc;
  border-radius: 4px;
  font-size: 14px;
  line-height: 1.5;
  outline: none;
  
  &:focus {
    border-color: #0073e6;
  }
`;

const SearchInputWrapper = styled.div`
  position: relative;
  width: 100%;
  
  svg {
    position: absolute;
    left: 12px;
    top: 50%;
    transform: translateY(-50%);
    color: #666;
    width: 16px;
    height: 16px;
    pointer-events: none;
  }
`;

const DropdownMenu = styled.div<{ $top: number; $left: number; $width: number }>`
  position: fixed;
  top: ${(props) => props.$top}px;
  left: ${(props) => props.$left}px;
  width: ${(props) => props.$width}px;
  max-height: 300px;
  overflow-y: auto;
  background: white;
  border: 1px solid #e5e7eb;
  border-radius: 6px;
  box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1), 0 4px 6px -2px rgba(0, 0, 0, 0.05);
  z-index: ${LAYERS.popup};
`;

const MenuItem = styled.div<{ $disabled?: boolean }>`
  padding: 10px 12px;
  cursor: ${(props) => (props.$disabled ? "default" : "pointer")};
  color: ${(props) => (props.$disabled ? "#9ca3af" : "#374151")};
  font-size: 14px;
  
  &:hover {
    background: ${(props) => (props.$disabled ? "transparent" : "#f3f4f6")};
  }
`;

/** Where a resource is already used, by `resourceUsageKey` (`space:externalId`). */
export type ResourceUsage = {
  /** Used on the sheet of the shape being linked. */
  onSheet: ReadonlySet<string>;
  /** Used by any shape of the blueprint. */
  onBlueprint: ReadonlySet<string>;
};

export const resourceUsageKey = instanceKey;

const isUsedIn = (keys: ReadonlySet<string>, space: string | undefined, externalId: string) =>
  keys.has(resourceUsageKey(space, externalId)) || keys.has(resourceUsageKey("", externalId));

export const ON_THIS_SHEET_LABEL = "On this sheet";
export const ON_BLUEPRINT_LABEL = "On blueprint";

export type ResourceAutoCompleteProps = {
  placeholder: string;
  resourceType: "TIMESERIES" | "ASSET";
  /** Associates the search input with an external <label htmlFor="..."> */
  inputId?: string;
  value?: {
    value?: string;
    label?: string;
  };
  defaultValue?: string;
  setSelectedResource: (next: Timeseries | Asset) => void;
  /** Lists matches already on the sheet first, then the blueprint's, and badges them. */
  usage?: ResourceUsage;
};

type OptionType = {
  label: string;
  value: Asset | Timeseries;
  space?: string; // DMS space where the resource is stored
  /** Second line: external id with a description or the parent, so same-named matches differ. */
  detail?: string;
  fields?: SearchableFields;
};

type SearchInstance = {
  externalId: string;
  space: string;
  description?: unknown;
  parent?: { externalId?: string };
  unit?: unknown;
};

const text = (value: unknown) => (typeof value === "string" ? value.trim() : "");

/** External id (unless it is the title already), then the description or parent. */
function optionDetail(instance: SearchInstance, label: string): string {
  const extra =
    text(instance.description) ||
    (instance.parent?.externalId ? `Parent: ${instance.parent.externalId}` : "") ||
    text(instance.unit);
  return [instance.externalId === label ? "" : instance.externalId, extra]
    .filter(Boolean)
    .join(" · ");
}

type UsageMark = "sheet" | "blueprint" | undefined;

function usageMark(option: OptionType, usage?: ResourceUsage): UsageMark {
  if (!usage) return undefined;
  const { externalId } = option.value;
  if (!externalId) return undefined;
  if (isUsedIn(usage.onSheet, option.space, externalId)) return "sheet";
  if (isUsedIn(usage.onBlueprint, option.space, externalId)) return "blueprint";
  return undefined;
}

const usageGroup = (mark: UsageMark): UsageGroup =>
  mark === "sheet" ? 0 : mark === "blueprint" ? 1 : 2;

/** CDF relevance order is kept as the tiebreak; this is how many hits one search asks for. */
/** Most used resources fetched by id for one search, so a huge blueprint cannot flood the request. */
const MAX_USED_LOOKUPS = 300;

type FoundInstance = SearchInstance & {
  name?: unknown;
  aliases?: unknown;
};

function searchableFields(instance: FoundInstance, label: string): SearchableFields {
  return {
    name: label,
    externalId: instance.externalId,
    aliases: Array.isArray(instance.aliases)
      ? instance.aliases.filter((alias): alias is string => typeof alias === "string")
      : undefined,
    description: text(instance.description),
  };
}

const splitUsageKey = (key: string) => {
  const at = key.indexOf(":");
  return { space: key.slice(0, at), externalId: key.slice(at + 1) };
};

export const ResourceAutoComplete: FC<ResourceAutoCompleteProps> = ({
  placeholder,
  resourceType,
  inputId,
  defaultValue,
  setSelectedResource,
  usage,
}) => {
  const client = useCogniteSdk();
  const { config } = useAppConfig();
  const timeSeriesView = useMemo(
    () => config["Time Series"] ?? getAppSettingsFromNode()["Time Series"],
    [config]
  );
  const assetView = useMemo(() => config.Asset ?? getAppSettingsFromNode().Asset, [config]);
  const [inputValue, setInputValue] = useState<string>(defaultValue || "");
  const [options, setOptions] = useState<OptionType[]>([]);
  const [isOpen, setIsOpen] = useState(false);
  const [isLoading, setIsLoading] = useState(false);
  const searchIdRef = useRef(0);
  const inputRef = useRef<HTMLInputElement>(null);
  const [dropdownPosition, setDropdownPosition] = useState({ top: 0, left: 0, width: 0 });

  const usageRef = useRef(usage);
  usageRef.current = usage;
  // Used resources fetched by id once per usage snapshot, so repeated keystrokes cost no extra calls.
  const usedLookupRef = useRef<{
    usage: ResourceUsage | undefined;
    requested: Set<string>;
    found: Map<string, FoundInstance>;
  }>({ usage: undefined, requested: new Set(), found: new Map() });

  /** Used resources outside CDF's top hits that still match the query, fetched by id and matched locally. */
  const loadUsedMatches = useCallback(
    async (input: string, hits: FoundInstance[]): Promise<FoundInstance[]> => {
      const currentUsage = usageRef.current;
      if (!client || !currentUsage) return [];
      const lookup = usedLookupRef.current;
      if (lookup.usage !== currentUsage) {
        lookup.usage = currentUsage;
        lookup.requested = new Set();
        lookup.found = new Map();
      }
      const hitKeys = new Set(hits.map((hit) => instanceKey(hit.space, hit.externalId)));
      const hitIds = new Set(hits.map((hit) => hit.externalId));
      const missingBySpace = new Map<string, string[]>();
      let budget = MAX_USED_LOOKUPS;
      for (const key of new Set([...currentUsage.onSheet, ...currentUsage.onBlueprint])) {
        const { space, externalId } = splitUsageKey(key);
        if (!externalId || lookup.requested.has(key)) continue;
        if (hitKeys.has(key) || (space === "" && hitIds.has(externalId))) continue;
        if (budget-- <= 0) break;
        missingBySpace.set(space, [...(missingBySpace.get(space) ?? []), externalId]);
        lookup.requested.add(key);
      }
      const retrieve = resourceType === "ASSET" ? retrieveAssets : retrieveTimeSeries;
      const view = resourceType === "ASSET" ? assetView : timeSeriesView;
      await Promise.all(
        [...missingBySpace].map(async ([space, ids]) => {
          try {
            const instances = await retrieve(client, ids, space || undefined, view);
            for (const instance of instances) {
              lookup.found.set(instanceKey(instance.space, instance.externalId), instance);
            }
          } catch (error) {
            log.warn("Could not look up used resources", error);
          }
        })
      );
      return [...lookup.found.values()].filter((instance) => {
        if (hitKeys.has(instanceKey(instance.space, instance.externalId))) return false;
        const label = text(instance.name) || instance.externalId;
        return matchesQueryLocally(input, searchableFields(instance, label));
      });
    },
    [client, resourceType, assetView, timeSeriesView]
  );

  const performSearch = useCallback(
    async (input: string) => {
      if (!input || input.trim().length === 0 || !client) {
        setOptions([]);
        setIsOpen(false);
        return;
      }

      const currentSearchId = ++searchIdRef.current;
      setIsLoading(true);
      setIsOpen(true);

      try {
        const isAsset = resourceType === "ASSET";
        const view = isAsset ? assetView : timeSeriesView;
        if (!view) return;
        const hits: FoundInstance[] = isAsset
          ? await searchAssets(client, input, { limit: getLimits().searchResultLimit }, view)
          : await searchTimeSeries(client, input, { limit: getLimits().searchResultLimit }, view);
        if (currentSearchId !== searchIdRef.current) return;
        const usedMatches = await loadUsedMatches(input, hits);
        if (currentSearchId !== searchIdRef.current) return;

        const built = dedupeInstances([...hits, ...usedMatches]).map((instance): OptionType => {
          const legacy = isAsset
            ? cdmAssetToLegacy(instance as Parameters<typeof cdmAssetToLegacy>[0])
            : cdmTimeSeriesToLegacy(instance as Parameters<typeof cdmTimeSeriesToLegacy>[0]);
          const label = legacy.name || legacy.externalId || "Unnamed";
          return {
            label,
            value: legacy,
            space: instance.space, // Store the space for later use
            detail: optionDetail(instance, label),
            fields: searchableFields(instance, label),
          };
        });
        const currentUsage = usageRef.current;
        const rankOf = (option: OptionType): MatchRank =>
          option.fields ? matchRank(input, option.fields) : 4;
        setOptions(
          orderMatches(built, (option) => usageGroup(usageMark(option, currentUsage)), rankOf)
        );
      } catch (error) {
        log.error("Search error:", error);
        if (currentSearchId === searchIdRef.current) {
          setOptions([]);
        }
      } finally {
        if (currentSearchId === searchIdRef.current) {
          setIsLoading(false);
        }
      }
    },
    [client, resourceType, timeSeriesView, assetView, loadUsedMatches]
  );

  // Debounced search - use useMemo to ensure debounce isn't recreated
  const debouncedSearch = useMemo(
    () =>
      debounce((input: string) => {
        performSearch(input);
      }, 300),
    [performSearch]
  );
  // A keystroke just before the picker closes (Escape, Cancel, a pick) must not search afterwards.
  // Only on unmount: the debounce is rebuilt when its callback changes, mid-search.
  const debouncedSearchRef = useRef(debouncedSearch);
  debouncedSearchRef.current = debouncedSearch;
  useEffect(() => () => debouncedSearchRef.current.cancel(), []);

  useEffect(() => {
    if (!defaultValue || !client) return;

    // Note: We don't have the space here, so it will try multiple spaces
    if (resourceType === "TIMESERIES") {
      if (!timeSeriesView) return;
      retrieveTimeSeries(client, [defaultValue], undefined, timeSeriesView)
        .then((instances) => {
          if (instances.length > 0) {
            const legacyTimeseries = cdmTimeSeriesToLegacy(instances[0]);
            setSelectedResource(legacyTimeseries);
            setInputValue(legacyTimeseries.name || legacyTimeseries.externalId || "");

            // Populate options with the retrieved resource so dropdown shows it
            const option = {
              label: legacyTimeseries.name || legacyTimeseries.externalId || "Unnamed",
              value: legacyTimeseries,
              space: instances[0].space,
            };
            setOptions([option]);
          } else {
            log.warn("No timeseries found for defaultValue");
            // Create a mock timeseries if retrieval fails
            const mockTimeseries = {
              externalId: defaultValue,
              name: defaultValue,
              isString: false,
              metadata: {},
            } as Timeseries;
            setSelectedResource(mockTimeseries);
            setInputValue(defaultValue);

            // Add mock option to dropdown
            const mockOption = {
              label: defaultValue,
              value: mockTimeseries,
              space: undefined,
            };
            setOptions([mockOption]);
          }
        })
        .catch((error) => {
          log.error("Error retrieving timeseries:", error);
          // Don't create mock on error - let user search again
        });
    } else if (resourceType === "ASSET") {
      if (!assetView) return;
      retrieveAssets(client, [defaultValue], undefined, assetView)
        .then((instances) => {
          if (instances.length > 0) {
            const legacyAsset = cdmAssetToLegacy(instances[0]);
            setSelectedResource(legacyAsset);
            setInputValue(legacyAsset.name || legacyAsset.externalId || "");

            // Populate options with the retrieved resource so dropdown shows it
            const option = {
              label: legacyAsset.name || legacyAsset.externalId || "Unnamed",
              value: legacyAsset,
              space: instances[0].space,
            };
            setOptions([option]);
          } else {
            log.warn("No asset found for defaultValue");
            // Create a mock asset if retrieval fails
            const mockAsset = {
              externalId: defaultValue,
              name: defaultValue,
              metadata: {},
            } as Asset;
            setSelectedResource(mockAsset);
            setInputValue(defaultValue);

            // Add mock option to dropdown
            const mockOption = {
              label: defaultValue,
              value: mockAsset,
              space: undefined,
            };
            setOptions([mockOption]);
          }
        })
        .catch((error) => {
          log.error("Error retrieving asset:", error);
          // Don't create mock on error - let user search again
        });
    }
  }, [defaultValue, resourceType, client, timeSeriesView, assetView, setSelectedResource]);

  const updateDropdownPosition = useCallback(() => {
    if (inputRef.current) {
      const rect = inputRef.current.getBoundingClientRect();
      setDropdownPosition({
        top: rect.bottom + 4,
        left: rect.left,
        width: rect.width,
      });
    }
  }, []);

  const handleInputChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    const value = e.target.value;
    setInputValue(value);
    debouncedSearch(value);
  };

  const handleSelect = (option: OptionType) => {
    // Attach space to the resource object as a custom property
    // Fallback to the view's space if option.space is not available
    const dmsSpace =
      option.space ||
      (resourceType === "ASSET"
        ? assetView?.space
        : resourceType === "TIMESERIES"
          ? timeSeriesView?.space
          : undefined);

    if (!dmsSpace) {
      log.warn("[ResourceAutoComplete] No DMS space found for selected resource", {
        resourceType,
        optionSpace: option.space,
        assetViewSpace: assetView?.space,
        timeSeriesViewSpace: timeSeriesView?.space,
      });
    }

    const resourceWithSpace = { ...option.value, _dmsSpace: dmsSpace } as (Asset | Timeseries) & {
      _dmsSpace?: string;
    };
    setSelectedResource(resourceWithSpace);
    setInputValue(option.label);
    setIsOpen(false);
    setOptions([]);
  };

  const handleFocus = () => {
    updateDropdownPosition();
    // Show dropdown if we have options or are loading, regardless of input value
    // This allows showing prefilled options even when input matches exactly
    if (options.length > 0 || isLoading) {
      setIsOpen(true);
    } else if (inputValue.trim()) {
      // If no options but we have input, trigger a search
      debouncedSearch(inputValue);
      setIsOpen(true);
    }
  };

  // Close dropdown when clicking outside
  useEffect(() => {
    const handleClickOutside = (e: MouseEvent) => {
      const target = e.target as HTMLElement;
      if (!target.closest("[data-resource-autocomplete]")) {
        setIsOpen(false);
      }
    };

    if (isOpen) {
      document.addEventListener("mousedown", handleClickOutside);
      return () => document.removeEventListener("mousedown", handleClickOutside);
    }
  }, [isOpen]);

  // Update position on scroll/resize
  useEffect(() => {
    if (isOpen) {
      updateDropdownPosition();
      window.addEventListener("scroll", updateDropdownPosition, true);
      window.addEventListener("resize", updateDropdownPosition);
      return () => {
        window.removeEventListener("scroll", updateDropdownPosition, true);
        window.removeEventListener("resize", updateDropdownPosition);
      };
    }
  }, [isOpen, updateDropdownPosition]);

  const sortedOptions = options;

  const renderDropdownMenu = () => {
    if (!isOpen) return null;

    const content = isLoading ? (
      <MenuItem $disabled>Loading...</MenuItem>
    ) : sortedOptions.length > 0 ? (
      sortedOptions.map((option, index) => {
        const mark = usageMark(option, usage);
        return (
          <MenuItem
            key={`option-${resourceUsageKey(option.space, option.value.externalId ?? String(index))}`}
            onClick={() => handleSelect(option)}
          >
            <div className="flex items-center justify-between gap-2">
              <span className="min-w-0 break-words">{option.label}</span>
              {mark ? (
                <span className="shrink-0 rounded bg-gray-100 px-1.5 py-0.5 text-xs text-gray-600">
                  {mark === "sheet" ? ON_THIS_SHEET_LABEL : ON_BLUEPRINT_LABEL}
                </span>
              ) : null}
            </div>
            {option.detail ? (
              <div className="min-w-0 break-words text-xs text-gray-500">{option.detail}</div>
            ) : null}
          </MenuItem>
        );
      })
    ) : inputValue.trim() ? (
      <MenuItem $disabled>No results found</MenuItem>
    ) : null;

    if (!content) return null;

    return createPortal(
      <DropdownMenu
        $top={dropdownPosition.top}
        $left={dropdownPosition.left}
        $width={dropdownPosition.width}
        data-resource-autocomplete="menu"
      >
        {content}
      </DropdownMenu>,
      document.body
    );
  };

  return (
    <DropdownWrapper data-resource-autocomplete="wrapper">
      <SearchInputWrapper>
        <Icon type="Search" />
        <SearchInput
          ref={inputRef}
          id={inputId}
          placeholder={placeholder}
          value={inputValue}
          onChange={handleInputChange}
          onFocus={handleFocus}
        />
      </SearchInputWrapper>
      {renderDropdownMenu()}
    </DropdownWrapper>
  );
};
