import type { ImportConfirmState } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { MatchedRow } from "@/Blueprint/utils/parseRulesSpreadsheet";
import { formatSpreadsheetImportThreshold } from "@/Blueprint/utils/spreadsheetImportRuleNames";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { Button, Title, Tooltip } from "@cognite/cogs.js";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";

/** Candidates kept for an ambiguous row after user removals (by external id). */
function getKeptAmbiguousCandidates(
  row: MatchedRow,
  rowIndex: number,
  removals: Map<number, Set<string>>
): CogniteTimeSeriesInstance[] {
  if (!row.matchAmbiguous || row.matchedTsCandidates.length === 0) return [];
  const removed = removals.get(rowIndex);
  return row.matchedTsCandidates.filter((c) => c.externalId && !removed?.has(c.externalId));
}

const RULE_SHEET_COLUMNS = [
  {
    field: "ruleId",
    label: "ID",
    description: "Unique identifier for the rule — kept as text to preserve leading zeros",
  },
  {
    field: "description",
    label: "Description",
    description:
      "Summary of the operating envelope requirement — stored as rule metadata for agent access",
  },
  {
    field: "equipmentTag",
    label: "Asset Tag",
    description:
      "Specific machinery or vessel ID — used to link row to an asset shape on the blueprint",
  },
  {
    field: "component",
    label: "Component",
    description: "Specific part of the asset being monitored",
  },
  {
    field: "minValue",
    label: "Min Value",
    description: "Lower operating limit — floor threshold or range lower bound",
  },
  {
    field: "maxValue",
    label: "Max Value",
    description: "Upper operating limit — ceiling threshold or range upper bound",
  },
  {
    field: "value",
    label: "Limit Value (legacy)",
    description: "Legacy single-threshold column — use Min Value / Max Value when available",
  },
  {
    field: "units",
    label: "Units",
    description: "Unit of measure (e.g., ppm, psig, degF) — informational",
  },
  {
    field: "minOrMax",
    label: "Bound Type (legacy)",
    description:
      "Legacy Min/Max direction — range-schema imports use Min Value and Max Value instead",
  },
  {
    field: "tagToMeasure",
    label: "Timeseries Tag",
    description: "Historian tag name — matched to a CogniteTimeSeries by substring (not exact)",
  },
  {
    field: "reason",
    label: "Basis",
    description:
      "Why this limit exists (e.g., corrosion, safety) — stored as rule metadata for agent access",
  },
  {
    field: "reference",
    label: "Document Reference",
    description: "Technical manual or standard source — stored as rule metadata for agent access",
  },
] as const;

// ---------------------------------------------------------------------------
// TagOverrideInput (spreadsheet import — manual TS link for unmatched tags)
// ---------------------------------------------------------------------------

function TagOverrideInput({
  allTimeseries,
  value,
  onSelect,
  onClear,
}: {
  allTimeseries: CogniteTimeSeriesInstance[];
  value: CogniteTimeSeriesInstance | null | undefined;
  onSelect: (ts: CogniteTimeSeriesInstance) => void;
  onClear: () => void;
}) {
  const [q, setQ] = useState("");
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement>(null);
  const qLower = q.trim().toLowerCase();
  const filtered = useMemo(() => {
    if (!qLower) {
      return allTimeseries.slice(0, 20);
    }
    return allTimeseries
      .filter(
        (ts) =>
          (ts.name ?? "").toLowerCase().includes(qLower) ||
          (ts.externalId ?? "").toLowerCase().includes(qLower)
      )
      .slice(0, 20);
  }, [allTimeseries, qLower]);

  useEffect(() => {
    if (!open) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener("mousedown", handleClickOutside);
    return () => document.removeEventListener("mousedown", handleClickOutside);
  }, [open]);

  if (value) {
    return (
      <div className="flex flex-wrap items-center gap-1.5">
        <span className="text-emerald-800" title={value.externalId}>
          ✓ {value.name ?? value.externalId}
        </span>
        <Tooltip content="Clear">
          <button
            type="button"
            onClick={onClear}
            className="cursor-pointer border-none bg-transparent p-0 text-sm leading-none text-gray-500"
            aria-label="Clear manual timeseries"
          >
            ×
          </button>
        </Tooltip>
      </div>
    );
  }

  return (
    <div ref={containerRef} className="relative min-w-[180px] max-w-[280px]">
      <input
        type="search"
        placeholder="Search timeseries…"
        value={q}
        onChange={(e) => {
          setQ(e.target.value);
          setOpen(true);
        }}
        onFocus={() => setOpen(true)}
        onKeyDown={(e) => {
          if (e.key === "Escape") setOpen(false);
        }}
        className="w-full rounded border border-gray-300 px-2 py-1 font-inherit text-xs"
        autoComplete="off"
      />
      {open && filtered.length > 0 && (
        <ul className="absolute top-full right-0 left-0 z-[5] m-0 mt-0.5 max-h-[200px] list-none overflow-y-auto rounded border border-gray-200 bg-white p-0 text-[11px] shadow-[0_4px_12px_rgba(0,0,0,0.1)]">
          {filtered.map((ts) => (
            <li key={ts.externalId}>
              <button
                type="button"
                onClick={() => {
                  onSelect(ts);
                  setQ("");
                  setOpen(false);
                }}
                className="block w-full cursor-pointer border-none bg-transparent px-2 py-1.5 text-left text-[11px] text-gray-700"
                title={ts.externalId}
              >
                {ts.name ?? ts.externalId}
                <span className="block text-[10px] text-gray-400">{ts.externalId}</span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// ImportConfirmModal
// ---------------------------------------------------------------------------

type ImportConfirmModalProps = {
  state: ImportConfirmState;
  onConfirm: (
    overrides: Map<number, CogniteTimeSeriesInstance>,
    removals: Map<number, Set<string>>
  ) => void;
  onCancel: () => void;
  loading: boolean;
};

export function ImportConfirmModal({
  state,
  onConfirm,
  onCancel,
  loading,
}: ImportConfirmModalProps) {
  const { parsed, matched, allTimeseries } = state;
  const [schemaOpen, setSchemaOpen] = useState(true);
  const [manualOverrides, setManualOverrides] = useState<Map<number, CogniteTimeSeriesInstance>>(
    () => new Map()
  );
  const [ambiguousRemovals, setAmbiguousRemovals] = useState<Map<number, Set<string>>>(
    () => new Map()
  );

  const setOverride = useCallback((rowIndex: number, ts: CogniteTimeSeriesInstance | null) => {
    setManualOverrides((prev) => {
      const next = new Map(prev);
      if (ts) next.set(rowIndex, ts);
      else next.delete(rowIndex);
      return next;
    });
  }, []);

  const removeAmbiguousCandidate = useCallback((rowIndex: number, externalId: string) => {
    setAmbiguousRemovals((prev) => {
      const next = new Map(prev);
      const current = new Set(next.get(rowIndex) ?? []);
      current.add(externalId);
      next.set(rowIndex, current);
      return next;
    });
  }, []);

  const { matchedCount, ambiguousCount, unmatchedCount } = useMemo(() => {
    let matchedN = 0;
    let ambiguousN = 0;
    let unmatchedN = 0;
    for (let i = 0; i < matched.length; i += 1) {
      const m = matched[i]!;
      if (manualOverrides.has(i)) {
        matchedN += 1;
        continue;
      }
      if (m.matchAmbiguous && m.matchedTsCandidates.length > 0) {
        const kept = getKeptAmbiguousCandidates(m, i, ambiguousRemovals);
        if (kept.length === 0) {
          unmatchedN += 1;
        } else {
          matchedN += 1;
          if (kept.length > 1) ambiguousN += 1;
        }
        continue;
      }
      if (m.matchedTs !== null) matchedN += 1;
      else unmatchedN += 1;
    }
    return { matchedCount: matchedN, ambiguousCount: ambiguousN, unmatchedCount: unmatchedN };
  }, [matched, ambiguousRemovals, manualOverrides]);

  return (
    <div className="mx-auto max-w-[1100px] px-6 py-8">
      {/* Back button */}
      <button
        type="button"
        onClick={onCancel}
        className="mb-5 inline-flex cursor-pointer items-center gap-1.5 border-none bg-transparent text-[13px] text-gray-500"
      >
        ← Back to Rule Library
      </button>

      <Title level={3} className="mb-1">
        Confirm Spreadsheet Import
      </Title>
      <p className="m-0 mb-5 text-[13px] text-gray-500">
        {parsed.rows.length} rows parsed · {matchedCount} timeseries matched · {ambiguousCount}{" "}
        ambiguous · {unmatchedCount} unmatched
      </p>

      {/* Match summary bar */}
      <div className="mb-5 flex flex-wrap gap-4">
        <span className="rounded-xl bg-emerald-100 px-2.5 py-1 text-xs font-semibold text-emerald-800">
          ✓ {matchedCount} matched
        </span>
        {ambiguousCount > 0 && (
          <span className="rounded-xl bg-orange-200 px-2.5 py-1 text-xs font-semibold text-amber-800">
            ⚠ {ambiguousCount} ambiguous
          </span>
        )}
        {unmatchedCount > 0 && (
          <span className="rounded-xl bg-amber-100 px-2.5 py-1 text-xs font-semibold text-amber-800">
            — {unmatchedCount} unmatched
          </span>
        )}
      </div>

      {/* Column Overview (collapsible) */}
      <div className="mb-5 overflow-hidden rounded-lg border border-gray-200">
        <button
          type="button"
          onClick={() => setSchemaOpen((v) => !v)}
          className="flex w-full cursor-pointer items-center justify-between border-none bg-gray-50 px-4 py-2.5 text-[13px] font-semibold text-gray-700"
        >
          <span>Schema Overview</span>
          <span
            className={`transition-transform duration-150 ${schemaOpen ? "rotate-180" : "rotate-0"}`}
          >
            ▼
          </span>
        </button>
        {schemaOpen && (
          <div className="overflow-x-auto">
            <table className="w-full border-collapse text-xs">
              <thead>
                <tr className="bg-gray-100">
                  <th className="px-3 py-1.5 text-left font-semibold whitespace-nowrap text-gray-700">
                    Field
                  </th>
                  <th className="px-3 py-1.5 text-left font-semibold whitespace-nowrap text-gray-700">
                    Display Label
                  </th>
                  <th className="px-3 py-1.5 text-left font-semibold text-gray-700">Description</th>
                </tr>
              </thead>
              <tbody>
                {RULE_SHEET_COLUMNS.map((col) => (
                  <tr key={col.field} className="border-t border-gray-100">
                    <td className="px-3 py-1.5 font-mono whitespace-nowrap text-gray-500">
                      {col.field}
                    </td>
                    <td className="px-3 py-1.5 font-semibold whitespace-nowrap text-gray-900">
                      {col.label}
                    </td>
                    <td className="px-3 py-1.5 text-gray-700">{col.description}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Full rules table */}
      <div className="mb-6">
        <p className="m-0 mb-2 text-[13px] font-semibold text-gray-700">
          Rules to be created ({matched.length})
        </p>
        <div className="max-h-[480px] overflow-x-auto overflow-y-auto rounded-lg border border-gray-200">
          <table className="w-full border-collapse text-xs">
            <thead className="sticky top-0 z-[1]">
              <tr className="bg-gray-50">
                {[
                  "ID",
                  "Description",
                  "Asset Tag",
                  "Component",
                  "Type",
                  "Min",
                  "Max",
                  "Range",
                  "Units",
                  "Tag",
                  "Matched TS",
                  "Basis",
                  "Document Ref",
                ].map((h) => (
                  <th
                    key={h}
                    className="border-b border-gray-200 px-2.5 py-1.5 text-left font-semibold whitespace-nowrap text-gray-700"
                  >
                    {h}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {matched.map((row, idx) => {
                const hasOverride = manualOverrides.has(idx);
                const keptAmbiguous =
                  row.matchAmbiguous && row.matchedTsCandidates.length > 0
                    ? getKeptAmbiguousCandidates(row, idx, ambiguousRemovals)
                    : [];
                const isUnmatched =
                  !hasOverride &&
                  (row.matchedTs === null ||
                    (row.matchAmbiguous &&
                      row.matchedTsCandidates.length > 0 &&
                      keptAmbiguous.length === 0));
                const isAmbiguous = !hasOverride && row.matchAmbiguous && keptAmbiguous.length > 1;
                const rowBgClass = isUnmatched ? "bg-amber-50" : isAmbiguous ? "bg-orange-50" : "";
                const threshold = formatSpreadsheetImportThreshold(row);
                return (
                  <tr
                    key={`match-row|${matched
                      .slice(0, idx + 1)
                      .map((r) => r.ruleId)
                      .join("|")}`}
                    className={`border-t border-gray-100 ${rowBgClass}`}
                  >
                    <td className="px-2.5 py-1.5 font-mono whitespace-nowrap">{row.ruleId}</td>
                    <td className="max-w-[200px] truncate px-2.5 py-1.5" title={row.description}>
                      {row.description}
                    </td>
                    <td className="px-2.5 py-1.5 whitespace-nowrap">{row.equipmentTag}</td>
                    <td className="px-2.5 py-1.5 whitespace-nowrap">{row.component}</td>
                    <td className="px-2.5 py-1.5 font-semibold whitespace-nowrap">
                      {threshold.typeLabel}
                    </td>
                    <td className="px-2.5 py-1.5 text-right font-mono whitespace-nowrap">
                      {threshold.min}
                    </td>
                    <td className="px-2.5 py-1.5 text-right font-mono whitespace-nowrap">
                      {threshold.max}
                    </td>
                    <td
                      className="px-2.5 py-1.5 text-right font-mono whitespace-nowrap"
                      title={threshold.range}
                    >
                      {threshold.range}
                    </td>
                    <td className="px-2.5 py-1.5 whitespace-nowrap">{row.units}</td>
                    <td className="px-2.5 py-1.5 font-mono whitespace-nowrap">{row.singleTag}</td>
                    <td className="px-2.5 py-1.5 align-top whitespace-nowrap">
                      {hasOverride ? (
                        <div className="flex flex-col gap-1.5">
                          <span
                            className="text-emerald-800"
                            title={manualOverrides.get(idx)?.externalId}
                          >
                            ✓{" "}
                            {manualOverrides.get(idx)?.name ?? manualOverrides.get(idx)?.externalId}
                          </span>
                          <button
                            type="button"
                            onClick={() => setOverride(idx, null)}
                            className="cursor-pointer self-start rounded border border-gray-200 bg-white px-2 py-0.5 text-[11px] text-gray-500"
                          >
                            Clear manual selection
                          </button>
                        </div>
                      ) : isUnmatched ? (
                        <div className="flex flex-col gap-1.5">
                          <span className="text-amber-700">⚠ no match</span>
                          <TagOverrideInput
                            allTimeseries={allTimeseries}
                            value={manualOverrides.get(idx)}
                            onSelect={(ts) => setOverride(idx, ts)}
                            onClear={() => setOverride(idx, null)}
                          />
                        </div>
                      ) : row.matchAmbiguous && keptAmbiguous.length > 0 ? (
                        <div className="flex flex-col gap-2">
                          <span className="text-[11px] font-semibold text-orange-800">
                            {keptAmbiguous.length > 1
                              ? "Multiple matches — remove unwanted:"
                              : "Matched timeseries:"}
                          </span>
                          <div className="flex flex-wrap gap-1.5">
                            {keptAmbiguous.map((ts) => (
                              <span
                                key={ts.externalId}
                                title={ts.externalId}
                                className={`inline-flex max-w-full items-center gap-1 rounded-md border px-2 py-1 text-[11px] ${
                                  keptAmbiguous.length > 1
                                    ? "border-orange-300 bg-orange-100 text-orange-800"
                                    : "border-emerald-300 bg-emerald-100 text-emerald-800"
                                }`}
                              >
                                <span className="max-w-[220px] truncate">
                                  {ts.name ?? ts.externalId}
                                </span>
                                <Tooltip content="Unlink">
                                  <button
                                    type="button"
                                    onClick={() => removeAmbiguousCandidate(idx, ts.externalId)}
                                    aria-label={`Unlink timeseries ${ts.name ?? ts.externalId}`}
                                    className="shrink-0 cursor-pointer border-none bg-transparent p-0 text-sm leading-none text-inherit"
                                  >
                                    ×
                                  </button>
                                </Tooltip>
                              </span>
                            ))}
                          </div>
                        </div>
                      ) : (
                        <span className="text-emerald-800">✓ {row.matchedTs?.name}</span>
                      )}
                    </td>
                    <td className="max-w-[160px] truncate px-2.5 py-1.5" title={row.reason}>
                      {row.reason}
                    </td>
                    <td className="max-w-[160px] truncate px-2.5 py-1.5" title={row.reference}>
                      {row.reference}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>

      {/* Action buttons */}
      <div className="flex gap-3">
        <Button
          type="primary"
          loading={loading}
          onClick={() => onConfirm(manualOverrides, ambiguousRemovals)}
        >
          Confirm &amp; Import ({parsed.rows.length} rows)
        </Button>
        <Button type="ghost" onClick={onCancel} disabled={loading}>
          Cancel
        </Button>
      </div>
    </div>
  );
}
