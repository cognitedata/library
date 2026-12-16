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
      <div style={{ display: "flex", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
        <span style={{ color: "#065f46" }} title={value.externalId}>
          ✓ {value.name ?? value.externalId}
        </span>
        <Tooltip content="Clear">
          <button
            type="button"
            onClick={onClear}
            style={{
              background: "none",
              border: "none",
              cursor: "pointer",
              color: "#6b7280",
              fontSize: 14,
              lineHeight: 1,
              padding: 0,
            }}
            aria-label="Clear manual timeseries"
          >
            ×
          </button>
        </Tooltip>
      </div>
    );
  }

  return (
    <div ref={containerRef} style={{ position: "relative", minWidth: 180, maxWidth: 280 }}>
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
        style={{
          width: "100%",
          fontSize: 12,
          padding: "4px 8px",
          border: "1px solid #d1d5db",
          borderRadius: 4,
          fontFamily: "inherit",
        }}
        autoComplete="off"
      />
      {open && filtered.length > 0 && (
        <ul
          style={{
            position: "absolute",
            zIndex: 5,
            left: 0,
            right: 0,
            top: "100%",
            margin: "2px 0 0",
            padding: 0,
            listStyle: "none",
            maxHeight: 200,
            overflowY: "auto",
            background: "#fff",
            border: "1px solid #e5e7eb",
            borderRadius: 4,
            boxShadow: "0 4px 12px rgba(0,0,0,0.1)",
            fontSize: 11,
          }}
        >
          {filtered.map((ts) => (
            <li key={ts.externalId}>
              <button
                type="button"
                onClick={() => {
                  onSelect(ts);
                  setQ("");
                  setOpen(false);
                }}
                style={{
                  display: "block",
                  width: "100%",
                  textAlign: "left",
                  padding: "6px 8px",
                  border: "none",
                  background: "none",
                  cursor: "pointer",
                  fontSize: 11,
                  color: "#374151",
                }}
                title={ts.externalId}
              >
                {ts.name ?? ts.externalId}
                <span style={{ color: "#9ca3af", display: "block", fontSize: 10 }}>
                  {ts.externalId}
                </span>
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
    <div style={{ maxWidth: 1100, margin: "0 auto", padding: "32px 24px" }}>
      {/* Back button */}
      <button
        type="button"
        onClick={onCancel}
        style={{
          display: "inline-flex",
          alignItems: "center",
          gap: 6,
          marginBottom: 20,
          background: "none",
          border: "none",
          cursor: "pointer",
          fontSize: 13,
          color: "#6b7280",
        }}
      >
        ← Back to Rule Library
      </button>

      <Title level={3} style={{ marginBottom: 4 }}>
        Confirm Spreadsheet Import
      </Title>
      <p style={{ margin: "0 0 20px", fontSize: 13, color: "#6b7280" }}>
        {parsed.rows.length} rows parsed · {matchedCount} timeseries matched · {ambiguousCount}{" "}
        ambiguous · {unmatchedCount} unmatched
      </p>

      {/* Match summary bar */}
      <div style={{ display: "flex", gap: 16, marginBottom: 20, flexWrap: "wrap" }}>
        <span
          style={{
            fontSize: 12,
            padding: "4px 10px",
            borderRadius: 12,
            background: "#d1fae5",
            color: "#065f46",
            fontWeight: 600,
          }}
        >
          ✓ {matchedCount} matched
        </span>
        {ambiguousCount > 0 && (
          <span
            style={{
              fontSize: 12,
              padding: "4px 10px",
              borderRadius: 12,
              background: "#fed7aa",
              color: "#92400e",
              fontWeight: 600,
            }}
          >
            ⚠ {ambiguousCount} ambiguous
          </span>
        )}
        {unmatchedCount > 0 && (
          <span
            style={{
              fontSize: 12,
              padding: "4px 10px",
              borderRadius: 12,
              background: "#fef3c7",
              color: "#92400e",
              fontWeight: 600,
            }}
          >
            — {unmatchedCount} unmatched
          </span>
        )}
      </div>

      {/* Column Overview (collapsible) */}
      <div
        style={{
          marginBottom: 20,
          border: "1px solid #e5e7eb",
          borderRadius: 8,
          overflow: "hidden",
        }}
      >
        <button
          type="button"
          onClick={() => setSchemaOpen((v) => !v)}
          style={{
            width: "100%",
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            padding: "10px 16px",
            background: "#f9fafb",
            border: "none",
            cursor: "pointer",
            fontSize: 13,
            fontWeight: 600,
            color: "#374151",
          }}
        >
          <span>Schema Overview</span>
          <span
            style={{
              transform: schemaOpen ? "rotate(180deg)" : "rotate(0deg)",
              transition: "transform 150ms",
            }}
          >
            ▼
          </span>
        </button>
        {schemaOpen && (
          <div style={{ overflowX: "auto" }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
              <thead>
                <tr style={{ background: "#f3f4f6" }}>
                  <th
                    style={{
                      textAlign: "left",
                      padding: "6px 12px",
                      fontWeight: 600,
                      color: "#374151",
                      whiteSpace: "nowrap",
                    }}
                  >
                    Field
                  </th>
                  <th
                    style={{
                      textAlign: "left",
                      padding: "6px 12px",
                      fontWeight: 600,
                      color: "#374151",
                      whiteSpace: "nowrap",
                    }}
                  >
                    Display Label
                  </th>
                  <th
                    style={{
                      textAlign: "left",
                      padding: "6px 12px",
                      fontWeight: 600,
                      color: "#374151",
                    }}
                  >
                    Description
                  </th>
                </tr>
              </thead>
              <tbody>
                {RULE_SHEET_COLUMNS.map((col) => (
                  <tr key={col.field} style={{ borderTop: "1px solid #f3f4f6" }}>
                    <td
                      style={{
                        padding: "6px 12px",
                        fontFamily: "monospace",
                        color: "#6b7280",
                        whiteSpace: "nowrap",
                      }}
                    >
                      {col.field}
                    </td>
                    <td
                      style={{
                        padding: "6px 12px",
                        fontWeight: 600,
                        color: "#111827",
                        whiteSpace: "nowrap",
                      }}
                    >
                      {col.label}
                    </td>
                    <td style={{ padding: "6px 12px", color: "#374151" }}>{col.description}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Full rules table */}
      <div style={{ marginBottom: 24 }}>
        <p style={{ margin: "0 0 8px", fontSize: 13, fontWeight: 600, color: "#374151" }}>
          Rules to be created ({matched.length})
        </p>
        <div
          style={{
            overflowX: "auto",
            overflowY: "auto",
            maxHeight: 480,
            border: "1px solid #e5e7eb",
            borderRadius: 8,
          }}
        >
          <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
            <thead style={{ position: "sticky", top: 0, zIndex: 1 }}>
              <tr style={{ background: "#f9fafb" }}>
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
                    style={{
                      textAlign: "left",
                      padding: "6px 10px",
                      fontWeight: 600,
                      color: "#374151",
                      whiteSpace: "nowrap",
                      borderBottom: "1px solid #e5e7eb",
                    }}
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
                const rowBg = isUnmatched ? "#fffbeb" : isAmbiguous ? "#fff7ed" : undefined;
                const threshold = formatSpreadsheetImportThreshold(row);
                return (
                  <tr
                    key={`match-row|${matched
                      .slice(0, idx + 1)
                      .map((r) => r.ruleId)
                      .join("|")}`}
                    style={{ borderTop: "1px solid #f3f4f6", background: rowBg }}
                  >
                    <td
                      style={{ padding: "6px 10px", fontFamily: "monospace", whiteSpace: "nowrap" }}
                    >
                      {row.ruleId}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        maxWidth: 200,
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={row.description}
                    >
                      {row.description}
                    </td>
                    <td style={{ padding: "6px 10px", whiteSpace: "nowrap" }}>
                      {row.equipmentTag}
                    </td>
                    <td style={{ padding: "6px 10px", whiteSpace: "nowrap" }}>{row.component}</td>
                    <td style={{ padding: "6px 10px", whiteSpace: "nowrap", fontWeight: 600 }}>
                      {threshold.typeLabel}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        textAlign: "right",
                        whiteSpace: "nowrap",
                        fontFamily: "monospace",
                      }}
                    >
                      {threshold.min}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        textAlign: "right",
                        whiteSpace: "nowrap",
                        fontFamily: "monospace",
                      }}
                    >
                      {threshold.max}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        textAlign: "right",
                        whiteSpace: "nowrap",
                        fontFamily: "monospace",
                      }}
                      title={threshold.range}
                    >
                      {threshold.range}
                    </td>
                    <td style={{ padding: "6px 10px", whiteSpace: "nowrap" }}>{row.units}</td>
                    <td
                      style={{ padding: "6px 10px", fontFamily: "monospace", whiteSpace: "nowrap" }}
                    >
                      {row.singleTag}
                    </td>
                    <td style={{ padding: "6px 10px", whiteSpace: "nowrap", verticalAlign: "top" }}>
                      {hasOverride ? (
                        <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                          <span
                            style={{ color: "#065f46" }}
                            title={manualOverrides.get(idx)?.externalId}
                          >
                            ✓{" "}
                            {manualOverrides.get(idx)?.name ?? manualOverrides.get(idx)?.externalId}
                          </span>
                          <button
                            type="button"
                            onClick={() => setOverride(idx, null)}
                            style={{
                              alignSelf: "flex-start",
                              fontSize: 11,
                              padding: "2px 8px",
                              borderRadius: 4,
                              border: "1px solid #e5e7eb",
                              background: "#fff",
                              cursor: "pointer",
                              color: "#6b7280",
                            }}
                          >
                            Clear manual selection
                          </button>
                        </div>
                      ) : isUnmatched ? (
                        <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                          <span style={{ color: "#b45309" }}>⚠ no match</span>
                          <TagOverrideInput
                            allTimeseries={allTimeseries}
                            value={manualOverrides.get(idx)}
                            onSelect={(ts) => setOverride(idx, ts)}
                            onClear={() => setOverride(idx, null)}
                          />
                        </div>
                      ) : row.matchAmbiguous && keptAmbiguous.length > 0 ? (
                        <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                          <span style={{ fontSize: 11, color: "#9a3412", fontWeight: 600 }}>
                            {keptAmbiguous.length > 1
                              ? "Multiple matches — remove unwanted:"
                              : "Matched timeseries:"}
                          </span>
                          <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
                            {keptAmbiguous.map((ts) => (
                              <span
                                key={ts.externalId}
                                title={ts.externalId}
                                style={{
                                  display: "inline-flex",
                                  alignItems: "center",
                                  gap: 4,
                                  padding: "4px 8px",
                                  borderRadius: 6,
                                  background: keptAmbiguous.length > 1 ? "#ffedd5" : "#d1fae5",
                                  border: `1px solid ${keptAmbiguous.length > 1 ? "#fdba74" : "#6ee7b7"}`,
                                  fontSize: 11,
                                  color: keptAmbiguous.length > 1 ? "#9a3412" : "#065f46",
                                  maxWidth: "100%",
                                }}
                              >
                                <span
                                  style={{
                                    overflow: "hidden",
                                    textOverflow: "ellipsis",
                                    whiteSpace: "nowrap",
                                    maxWidth: 220,
                                  }}
                                >
                                  {ts.name ?? ts.externalId}
                                </span>
                                <Tooltip content="Unlink">
                                  <button
                                    type="button"
                                    onClick={() => removeAmbiguousCandidate(idx, ts.externalId)}
                                    aria-label={`Unlink timeseries ${ts.name ?? ts.externalId}`}
                                    style={{
                                      flexShrink: 0,
                                      border: "none",
                                      background: "transparent",
                                      cursor: "pointer",
                                      padding: 0,
                                      fontSize: 14,
                                      lineHeight: 1,
                                      color: "inherit",
                                    }}
                                  >
                                    ×
                                  </button>
                                </Tooltip>
                              </span>
                            ))}
                          </div>
                        </div>
                      ) : (
                        <span style={{ color: "#065f46" }}>✓ {row.matchedTs?.name}</span>
                      )}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        maxWidth: 160,
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={row.reason}
                    >
                      {row.reason}
                    </td>
                    <td
                      style={{
                        padding: "6px 10px",
                        maxWidth: 160,
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={row.reference}
                    >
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
      <div style={{ display: "flex", gap: 12 }}>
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
