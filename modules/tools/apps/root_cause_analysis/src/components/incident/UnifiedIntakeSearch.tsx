import { Input } from '@cognite/aura/components/input';
import { Label } from '@cognite/aura/components/label';
import { Loader } from '@cognite/aura/components/loader';
import { Fragment, useEffect, useLayoutEffect, useRef } from 'react';

import { useAutoselectSingleSearchResult } from '@/hooks/useAutoselectSingleSearchResult';
import {
  type IntakeEntrySearchResult,
  useIntakeEntrySearch,
} from '@/hooks/useIntakeEntrySearch';
import { cn } from '@/lib/utils';
import { getIntakeSelectionConfig, INTAKE_SELECTION_KINDS } from '@/services/cdfViews';
import { buildIntakeSelectionFromSearchResult } from '@/services/intakeSelection';
import type { AssetSummary } from '@/types/asset';

interface UnifiedIntakeSearchProps {
  enabled: boolean;
  onSelectResult: (result: IntakeEntrySearchResult) => void;
  assetOnly?: boolean;
  label?: string;
  placeholder?: string;
  inputId?: string;
}

export function UnifiedIntakeSearch({
  enabled,
  onSelectResult,
  assetOnly = false,
  label = 'Search assets or notifications',
  placeholder = 'Search by asset or notification ID or name…',
  inputId = 'intake-search',
}: UnifiedIntakeSearchProps) {
  const inputRef = useRef<HTMLInputElement>(null);
  const {
    results,
    inputQuery,
    activeQuery,
    isSearching,
    partialSearchWarning,
    error,
    search,
  } = useIntakeEntrySearch();

  const visibleResults = assetOnly
    ? results.filter(
        (result): result is Extract<IntakeEntrySearchResult, { kind: 'asset' }> =>
          result.kind === 'asset',
      )
    : results;

  const isOpen = enabled && inputQuery.trim().length >= 2;

  useAutoselectSingleSearchResult({
    enabled: enabled && isOpen,
    activeQuery,
    isSearching,
    results: visibleResults,
    onSelect: onSelectResult,
  });

  useLayoutEffect(() => {
    if (!enabled ) return;
    inputRef.current?.focus();
  }, [enabled]);

  useEffect(() => {
    const node = inputRef.current;
    if (!node) return;

    function handleNativeInput(event: Event) {
      const value = (event.target as HTMLInputElement).value;
      search(value);
    }

    node.addEventListener('input', handleNativeInput);
    return () => node.removeEventListener('input', handleNativeInput);
  }, [search]);

  return (
    <div className="relative flex flex-col gap-2">
      <Label htmlFor={inputId}>{label}</Label>
      <div className="relative">
        {isSearching && (
          <div className="absolute right-3 top-1/2 -translate-y-1/2">
            <Loader size={16} />
          </div>
        )}
        <Input
          ref={inputRef}
          id={inputId}
          value={inputQuery}
          disabled={!enabled}
          onChange={(event) => {
            search(event.target.value);
          }}
          placeholder={placeholder}
        />
      </div>

      {partialSearchWarning && (
        <p className="text-sm text-amber-700" role="status">
          {partialSearchWarning}
        </p>
      )}

      {error && (
        <p className="text-sm text-destructive" role="alert">
          {error.message}
        </p>
      )}

      {isOpen && !isSearching && visibleResults.length === 0 && activeQuery.length >= 2 && (
        <p className="text-sm text-muted-foreground">
          No results found for &ldquo;{activeQuery}&rdquo;.
        </p>
      )}

      {isOpen && visibleResults.length > 0 && (
        <ul
          className={cn(
            'absolute top-full z-50 mt-1 max-h-72 w-full overflow-auto rounded-lg border border-border bg-background shadow-md',
          )}
          role="listbox"
          aria-label="Intake search results"
        >
          {INTAKE_SELECTION_KINDS.map((kind) => {
            const sectionResults = visibleResults.filter((result) => result.kind === kind);
            if (sectionResults.length === 0) {
              return null;
            }

            return (
              <Fragment key={kind}>
                <li className="px-3 py-1.5 text-xs font-semibold uppercase tracking-wider text-muted-foreground">
                  {getIntakeSelectionConfig(kind).searchSectionLabel}
                </li>
                {sectionResults.map((result) => {
                    const selection = buildIntakeSelectionFromSearchResult(result);
                  const resultKey =
                    result.kind === 'asset'
                      ? `${result.asset.space}:${result.asset.externalId}`
                      : `${result.notification.space}:${result.notification.externalId}`;

                  return (
                    <li key={resultKey} role="option">
                      {result.kind === 'asset' ? (
                        <AssetResultButton
                          asset={result.asset}
                          onSelect={() => onSelectResult(result)}
                        />
                      ) : (
                        <button
                          type="button"
                          className="flex w-full flex-col gap-0.5 px-3 py-2 text-left hover:bg-muted"
                          onClick={() => onSelectResult(result)}
                        >
                          <span className="text-sm font-medium text-foreground">
                            {selection.label}
                          </span>
                          <span className="text-xs text-muted-foreground font-mono">
                            {selection.detail}
                          </span>
                        </button>
                      )}
                    </li>
                  );
                })}
              </Fragment>
            );
          })}
        </ul>
      )}
    </div>
  );
}

function AssetResultButton({
  asset,
  onSelect,
}: {
  asset: AssetSummary;
  onSelect: () => void;
}) {
  return (
    <button
      type="button"
      className="flex w-full flex-col gap-0.5 px-3 py-2 text-left hover:bg-muted"
      onClick={onSelect}
    >
      <span className="text-sm font-medium text-foreground">{asset.name}</span>
      {asset.description && (
        <span className="text-xs text-muted-foreground line-clamp-2">{asset.description}</span>
      )}
      <span className="text-xs text-muted-foreground font-mono">{asset.externalId}</span>
    </button>
  );
}
