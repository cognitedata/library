import { LAYERS } from "@/utils/layers";
import { type CSSProperties, useCallback, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";

import type { AggregatedDataPoint } from "@/utils/timeseries";
import { formatTimestamp, formatValue } from "@/utils/timeseries";

const DEFAULT_PLOT_WIDTH = 260;

export type SparklineThreshold = {
  value: number;
  color: string;
  label?: string;
};

export type SparklineBand = {
  lo: number;
  hi: number;
  fill: string;
};

type SparklineChartProps = {
  data: AggregatedDataPoint[];
  chartHeight: number;
  axisHeight: number;
  unit?: string;
  thresholds?: SparklineThreshold[];
  bands?: SparklineBand[];
  /** Y-axis + wider plot area (TimeSeriesCard). */
  showYAxis?: boolean;
  /**
   * When set, x positions use wall-clock time so the line ends at the last bucket
   * and empty space extends to `max` (e.g. “now” vs last datapoint).
   */
  timeDomain?: { min: number; max: number };
};

type SeriesPoint = {
  timestamp: number;
  value: number;
};

function toSeriesPoints(data: AggregatedDataPoint[]): SeriesPoint[] {
  return data
    .map((p) => ({
      timestamp: p.timestamp,
      value: p.average,
    }))
    .filter((p): p is SeriesPoint => typeof p.value === "number");
}

/** X-axis tick under point i */
function xTickLabel(ts: number, prevTs: number | null, spanDays: number): string | null {
  const d = new Date(ts);
  if (prevTs == null) {
    return spanDays <= 14
      ? new Intl.DateTimeFormat(undefined, {
          month: "short",
          day: "numeric",
        }).format(d)
      : new Intl.DateTimeFormat(undefined, { month: "short" }).format(d);
  }
  const prev = new Date(prevTs);
  if (spanDays <= 14) {
    if (
      d.getFullYear() !== prev.getFullYear() ||
      d.getMonth() !== prev.getMonth() ||
      d.getDate() !== prev.getDate()
    ) {
      return new Intl.DateTimeFormat(undefined, {
        month: "short",
        day: "numeric",
      }).format(d);
    }
    return null;
  }
  if (d.getFullYear() !== prev.getFullYear() || d.getMonth() !== prev.getMonth()) {
    if (d.getFullYear() !== prev.getFullYear()) {
      return new Intl.DateTimeFormat(undefined, {
        month: "short",
        year: "2-digit",
      }).format(d);
    }
    return new Intl.DateTimeFormat(undefined, { month: "short" }).format(d);
  }
  return null;
}

/** X-axis ticks spread across [tMin, tMax] (calendar-aware labels). */
function buildTimeDomainXTicks(
  tMin: number,
  tMax: number,
  marginLeft: number,
  plotWidth: number,
  maxTicks: number
): { x: number; label: string }[] {
  const spanMs = tMax - tMin;
  if (spanMs <= 0 || !Number.isFinite(spanMs)) return [];
  const spanDays = spanMs / 86400000;
  const n = Math.max(2, Math.min(maxTicks, 8));
  const out: { x: number; label: string }[] = [];
  for (let k = 0; k < n; k++) {
    const ts = tMin + (k / (n - 1)) * spanMs;
    const prevTs = k > 0 ? tMin + ((k - 1) / (n - 1)) * spanMs : null;
    const label = xTickLabel(ts, prevTs, spanDays);
    if (!label) continue;
    const frac = (ts - tMin) / spanMs;
    const x = marginLeft + frac * plotWidth;
    out.push({ x, label });
  }
  return out;
}

/**
 * Widen [lo, hi] in value space when a plotted threshold would sit in the top
 * / bottom few percent of the range (would hug the chart edge after padding).
 */
function expandDomainForEdgeThresholds(
  lo: number,
  hi: number,
  thrVals: number[],
  edgeFrac = 0.1
): { lo: number; hi: number } {
  const range = hi - lo;
  if (range <= 0 || !Number.isFinite(range)) return { lo, hi };
  let nLo = lo;
  let nHi = hi;
  for (const tv of thrVals) {
    if (!Number.isFinite(tv) || tv < nLo || tv > nHi) continue;
    const f = (tv - nLo) / range;
    if (f < edgeFrac) {
      nLo -= range * (edgeFrac - f) * 1.35;
    } else if (f > 1 - edgeFrac) {
      nHi += range * (f - (1 - edgeFrac)) * 1.35;
    }
  }
  if (nHi <= nLo) return { lo, hi };
  return { lo: nLo, hi: nHi };
}

/**
 * Y domain from series values plus rule thresholds that lie "near" the data.
 * Far-away limits stay off-domain (drawn clipped at the chart edge) so the
 * series does not collapse into a thin band.
 */
function yDomainFromDataAndThresholds(
  values: number[],
  thresholds: SparklineThreshold[],
  bands: SparklineBand[] = []
): { lo: number; hi: number } {
  const bandVals = bands
    .flatMap((b) => [b.lo, b.hi])
    .filter((v): v is number => Number.isFinite(v));
  const thrVals = [
    ...thresholds.map((t) => t.value).filter((v): v is number => Number.isFinite(v)),
    ...bandVals,
  ];

  if (values.length === 0) {
    if (thrVals.length === 0) return { lo: 0, hi: 1 };
    const tmin = Math.min(...thrVals);
    const tmax = Math.max(...thrVals);
    let lo = tmin;
    let hi = tmax;
    if (hi <= lo) {
      lo -= 1;
      hi += 1;
    }
    const { lo: eLo, hi: eHi } = expandDomainForEdgeThresholds(lo, hi, thrVals);
    const pad = (eHi - eLo) * 0.1;
    return { lo: eLo - pad, hi: eHi + pad };
  }

  let vmin = Math.min(...values);
  let vmax = Math.max(...values);
  if (vmax <= vmin) {
    vmin -= 1;
    vmax += 1;
  }
  const span = vmax - vmin;
  const eps = Math.max(Math.abs(vmax) * 1e-9, 1e-12);
  const band = Math.max(8 * span, span + eps, Math.abs((vmin + vmax) / 2) * 0.015);

  const includedThr: number[] = [];
  let lo = vmin;
  let hi = vmax;
  for (const tv of thrVals) {
    if (tv >= vmin - band && tv <= vmax + band) {
      includedThr.push(tv);
      lo = Math.min(lo, tv);
      hi = Math.max(hi, tv);
    }
  }
  if (hi <= lo) {
    lo -= 1;
    hi += 1;
  }

  const { lo: eLo, hi: eHi } = expandDomainForEdgeThresholds(lo, hi, includedThr, 0.11);
  const padFrac = includedThr.length > 0 ? 0.12 : 0.08;
  const pad = (eHi - eLo) * padFrac;
  return { lo: eLo - pad, hi: eHi + pad };
}

function thresholdLabelY(
  y: number,
  clipped: boolean,
  nearTop: boolean,
  nearBottom: boolean
): number {
  if (clipped && nearTop) return y + 11;
  if (clipped && nearBottom) return y - 11;
  if (nearTop) return y + 10;
  if (nearBottom) return y - 10;
  return y - 3;
}

function formatLastDataTickLabel(ts: number): string {
  const d = new Date(ts);
  return new Intl.DateTimeFormat(undefined, {
    month: "short",
    day: "numeric",
  }).format(d);
}

/** If the time domain has a long empty tail after the last point, add an x tick at last data. */
function mergeLastDataTimeTick(
  tMin: number,
  tMax: number,
  lastTs: number,
  marginLeft: number,
  plotWidth: number,
  ticks: { x: number; label: string }[]
): { x: number; label: string }[] {
  const spanMs = tMax - tMin;
  if (spanMs <= 0 || !Number.isFinite(lastTs)) return ticks;
  const tail = tMax - lastTs;
  if (tail / spanMs < 0.07) return ticks;
  const xLast = marginLeft + ((lastTs - tMin) / spanMs) * plotWidth;
  const tooClose = ticks.some((t) => Math.abs(t.x - xLast) < Math.max(18, plotWidth * 0.06));
  if (tooClose) return ticks;
  return [...ticks, { x: xLast, label: formatLastDataTickLabel(lastTs) }].sort((a, b) => a.x - b.x);
}

function formatYTick(v: number): string {
  if (!Number.isFinite(v)) return "";
  const a = Math.abs(v);
  if (a >= 10000) return v.toFixed(0);
  if (a >= 100) return v.toFixed(1);
  if (a >= 10) return v.toFixed(2);
  return formatValue(v, 3, "");
}

function buildYTicks(lo: number, hi: number, maxTicks: number): number[] {
  const span = hi - lo;
  if (span <= 0 || !Number.isFinite(span)) return [lo, hi];
  const rough = span / Math.max(1, maxTicks - 1);
  const exp = Math.floor(Math.log10(rough));
  const frac = rough / 10 ** exp;
  let nice = 1;
  if (frac <= 1) nice = 1;
  else if (frac <= 2) nice = 2;
  else if (frac <= 5) nice = 5;
  else nice = 10;
  const step = nice * 10 ** exp;
  const ticks: number[] = [];
  let v = Math.ceil(lo / step) * step;
  let guard = 0;
  while (v <= hi + step * 0.001 && guard < 24) {
    if (v >= lo - 1e-9) ticks.push(v);
    v += step;
    guard += 1;
  }
  if (ticks.length === 0) return [lo, hi];
  return ticks;
}

export function SparklineChart({
  data,
  chartHeight,
  axisHeight,
  unit = "",
  thresholds = [],
  bands = [],
  showYAxis = false,
  timeDomain,
}: SparklineChartProps) {
  const wrapRef = useRef<HTMLDivElement>(null);
  const [hoveredIndex, setHoveredIndex] = useState<number | null>(null);
  const [tip, setTip] = useState<{ x: number; y: number } | null>(null);

  const points = useMemo(() => toSeriesPoints(data), [data]);

  const marginLeft = showYAxis ? 28 : 0;
  const plotWidth = DEFAULT_PLOT_WIDTH;
  const vbTotal = marginLeft + plotWidth;

  const layout = useMemo(() => {
    if (points.length === 0) {
      return null;
    }
    const values = points.map((p) => p.value);
    const { lo, hi } = yDomainFromDataAndThresholds(values, thresholds, bands);
    const range = hi - lo || 1;
    const pad = 4;
    const innerH = Math.max(1, chartHeight - pad * 2);
    const n = points.length;

    const tMin = timeDomain?.min;
    const tMax = timeDomain?.max;
    const useTime =
      tMin != null && tMax != null && Number.isFinite(tMin) && Number.isFinite(tMax) && tMax > tMin;

    const yAt = (v: number) => pad + (1 - (v - lo) / range) * innerH;

    let poly: string;
    if (useTime) {
      const spanT = (tMax as number) - (tMin as number);
      poly = points
        .map((p) => {
          const frac =
            spanT > 0 ? Math.min(1, Math.max(0, (p.timestamp - (tMin as number)) / spanT)) : 0.5;
          const x = marginLeft + frac * plotWidth;
          const y = yAt(p.value);
          return `${x},${y}`;
        })
        .join(" ");
    } else {
      const step = n <= 1 ? 0 : plotWidth / Math.max(1, n - 1);
      poly = points
        .map((p, i) => {
          const x = marginLeft + (n <= 1 ? plotWidth / 2 : i * step);
          const y = yAt(p.value);
          return `${x},${y}`;
        })
        .join(" ");
    }

    let xTicks: { x: number; label: string }[];
    if (useTime) {
      xTicks = buildTimeDomainXTicks(tMin as number, tMax as number, marginLeft, plotWidth, 6);
      const lastTs = points[points.length - 1]?.timestamp;
      if (lastTs != null) {
        xTicks = mergeLastDataTimeTick(
          tMin as number,
          tMax as number,
          lastTs,
          marginLeft,
          plotWidth,
          xTicks
        );
      }
    } else {
      const step = n <= 1 ? 0 : plotWidth / Math.max(1, n - 1);
      const spanMs =
        points.length >= 2 ? points[points.length - 1].timestamp - points[0].timestamp : 0;
      const spanDays = spanMs / 86400000;
      xTicks = [];
      for (let i = 0; i < points.length; i++) {
        const label = xTickLabel(
          points[i].timestamp,
          i > 0 ? points[i - 1].timestamp : null,
          spanDays
        );
        if (label) {
          xTicks.push({
            x: marginLeft + (n <= 1 ? plotWidth / 2 : i * step),
            label,
          });
        }
      }
    }

    const yTicks = showYAxis ? buildYTicks(lo, hi, 5) : [];

    const step = !useTime && n > 1 ? plotWidth / Math.max(1, n - 1) : plotWidth;

    return {
      poly,
      yAt,
      lo,
      hi,
      range,
      pad,
      innerH,
      step,
      n,
      xTicks,
      yTicks,
      marginLeft,
      plotWidth,
      useTime,
      tMin: useTime ? (tMin as number) : null,
      tMax: useTime ? (tMax as number) : null,
    };
  }, [
    points,
    chartHeight,
    showYAxis,
    marginLeft,
    plotWidth,
    timeDomain?.min,
    timeDomain?.max,
    thresholds,
    bands,
  ]);

  const nearestIndex = useCallback(
    (localX: number) => {
      if (!layout || layout.n <= 0) return 0;
      const inPlot = localX - layout.marginLeft;
      if (layout.useTime && layout.tMin != null && layout.tMax != null) {
        const span = layout.tMax - layout.tMin;
        if (span <= 0) return 0;
        const tHover = layout.tMin + (inPlot / layout.plotWidth) * span;
        let best = 0;
        let bestD = Number.POSITIVE_INFINITY;
        for (let i = 0; i < points.length; i++) {
          const d = Math.abs(points[i].timestamp - tHover);
          if (d < bestD) {
            bestD = d;
            best = i;
          }
        }
        return best;
      }
      if (layout.n <= 1) return 0;
      const t = (inPlot / layout.plotWidth) * (layout.n - 1);
      return Math.round(Math.min(layout.n - 1, Math.max(0, t)));
    },
    [layout, points]
  );

  const vbHeight = chartHeight + axisHeight;

  const onMove = (e: React.MouseEvent<HTMLDivElement>) => {
    if (!layout || points.length === 0) return;
    const rect = e.currentTarget.getBoundingClientRect();
    const scaleX = vbTotal / rect.width;
    const localX = (e.clientX - rect.left) * scaleX;
    const idx = nearestIndex(localX);
    setHoveredIndex(idx);
    setTip({
      x: e.clientX - rect.left,
      y: e.clientY - rect.top,
    });
  };

  const onLeave = () => {
    setHoveredIndex(null);
    setTip(null);
  };

  if (!layout || points.length === 0) {
    return null;
  }

  const {
    poly,
    n,
    step,
    xTicks,
    yTicks,
    marginLeft: ml,
    plotWidth: pw,
    useTime: layoutUseTime,
    tMin: layoutTMin,
    tMax: layoutTMax,
  } = layout;
  const hover = hoveredIndex != null ? points[hoveredIndex] : null;
  let hx = ml + (n <= 1 ? pw / 2 : (hoveredIndex ?? 0) * step);
  if (hover && layoutUseTime && layoutTMin != null && layoutTMax != null) {
    const spanT = layoutTMax - layoutTMin;
    hx =
      ml +
      (spanT > 0 ? Math.min(1, Math.max(0, (hover.timestamp - layoutTMin) / spanT)) * pw : pw / 2);
  }
  const hy = hoveredIndex != null ? layout.yAt(points[hoveredIndex].value) : 0;

  const clampY = (y: number) => Math.min(chartHeight - layout.pad, Math.max(layout.pad, y));

  const approxTooltipH = 52;
  const approxTooltipW = 140;
  const gapBelowPoint = 20;

  let tooltipStyle: CSSProperties | null = null;
  if (hover && tip && wrapRef.current) {
    const wrapEl = wrapRef.current;
    const wrapR = wrapEl.getBoundingClientRect();
    const wrapW = wrapEl.clientWidth || 200;
    const wrapH = wrapEl.clientHeight || vbHeight;

    let anchorY = tip.y;
    const svg = wrapEl.querySelector("svg");
    if (svg && vbHeight > 0) {
      const svgR = svg.getBoundingClientRect();
      const scaleY = svgR.height / vbHeight;
      anchorY = svgR.top - wrapR.top + hy * scaleY;
    }
    const anchorScreenY = wrapR.top + anchorY;

    let leftLocal = Math.min(wrapW - approxTooltipW - 8, Math.max(8, tip.x - approxTooltipW / 2));
    if (anchorY + gapBelowPoint + approxTooltipH > wrapH - 4) {
      leftLocal = Math.min(wrapW - approxTooltipW - 8, Math.max(8, tip.x + 12));
    }
    const screenLeft = wrapR.left + leftLocal;
    const screenTop = anchorScreenY + gapBelowPoint;
    const pad = 8;
    const vw =
      typeof globalThis !== "undefined" && "innerWidth" in globalThis
        ? globalThis.innerWidth
        : 9999;
    const clampedLeft = Math.min(vw - approxTooltipW - pad, Math.max(pad, screenLeft));

    tooltipStyle = {
      position: "fixed",
      left: clampedLeft,
      top: screenTop,
      padding: "6px 8px",
      borderRadius: 6,
      background: "rgba(26, 26, 46, 0.92)",
      color: "#fff",
      fontSize: 11,
      lineHeight: 1.35,
      pointerEvents: "none",
      boxShadow: "0 2px 8px rgba(0,0,0,0.2)",
      maxWidth: 200,
      zIndex: LAYERS.popup,
    };
  }

  const aspect = vbTotal / vbHeight;

  const tooltipNode =
    hover &&
    tip &&
    tooltipStyle &&
    typeof document !== "undefined" &&
    createPortal(
      <div style={tooltipStyle}>
        <div style={{ fontWeight: 600 }}>{formatValue(hover.value, 3, unit)}</div>
        <div style={{ opacity: 0.85, marginTop: 2 }}>{formatTimestamp(hover.timestamp)}</div>
      </div>,
      document.body
    );

  return (
    <>
      {tooltipNode}
      <div
        ref={wrapRef}
        style={{
          position: "relative",
          width: "100%",
          touchAction: "none",
          aspectRatio: aspect,
          overflow: "visible",
        }}
        onMouseMove={onMove}
        onMouseLeave={onLeave}
      >
        <svg
          width="100%"
          height="100%"
          viewBox={`0 0 ${vbTotal} ${vbHeight}`}
          preserveAspectRatio="xMidYMid meet"
          style={{ display: "block" }}
        >
          <title>Sparkline chart</title>
          <rect x={ml} y={0} width={pw} height={chartHeight} fill="transparent" />
          {showYAxis && yTicks.length > 0 && (
            <g pointerEvents="none">
              <line
                x1={ml}
                x2={ml}
                y1={layout.pad}
                y2={chartHeight - layout.pad}
                stroke="var(--cogs-greyscale-grey3, #ccc)"
                strokeWidth={1}
              />
              {yTicks.map((tv) => {
                const y = clampY(layout.yAt(tv));
                return (
                  <g key={`yt-${tv}`}>
                    <line
                      x1={ml - 3}
                      x2={ml}
                      y1={y}
                      y2={y}
                      stroke="var(--cogs-greyscale-grey3, #ccc)"
                      strokeWidth={1}
                    />
                    <text
                      x={ml - 4}
                      y={y + 3}
                      textAnchor="end"
                      fontSize="8"
                      fill="var(--cogs-text-tertiary, #888)"
                    >
                      {formatYTick(tv)}
                    </text>
                  </g>
                );
              })}
            </g>
          )}
          {bands.map((band, i) => {
            const effectiveLo = Number.isFinite(band.lo) ? band.lo : layout.lo;
            const effectiveHi = Number.isFinite(band.hi) ? band.hi : layout.hi;
            const yTopRaw = layout.yAt(effectiveHi);
            const yBottomRaw = layout.yAt(effectiveLo);
            const yTop = Math.max(layout.pad, Math.min(chartHeight - layout.pad, yTopRaw));
            const yBottom = Math.max(layout.pad, Math.min(chartHeight - layout.pad, yBottomRaw));
            const rectH = Math.max(0, yBottom - yTop);
            if (rectH <= 0) return null;
            return (
              <rect
                key={`band-${band.lo}-${band.hi}-${i}`}
                x={ml}
                y={yTop}
                width={pw}
                height={rectH}
                fill={band.fill}
                pointerEvents="none"
              />
            );
          })}
          {thresholds.map((t, i) => {
            const yRaw = layout.yAt(t.value);
            const y = clampY(yRaw);
            const clipped = Math.abs(yRaw - y) > 0.5;
            const innerTop = layout.pad;
            const innerBottom = chartHeight - layout.pad;
            const nearTop = y <= innerTop + 10;
            const nearBottom = y >= innerBottom - 10;
            const labelY = thresholdLabelY(y, clipped, nearTop, nearBottom);
            return (
              <g key={`${t.value}-${i}`}>
                {clipped ? (
                  <title>Limit is outside the plotted value range (line pinned to edge)</title>
                ) : null}
                <line
                  x1={ml}
                  x2={vbTotal - 4}
                  y1={y}
                  y2={y}
                  stroke={t.color}
                  strokeWidth={clipped ? 1.5 : 1}
                  strokeDasharray="4 3"
                  opacity={0.9}
                />
                <text x={vbTotal - 4} y={labelY} textAnchor="end" fontSize="9" fill={t.color}>
                  {t.label ?? formatValue(t.value, 2, unit)}
                </text>
              </g>
            );
          })}
          <polyline
            points={poly}
            fill="none"
            stroke="#4A67FB"
            strokeWidth="1.5"
            strokeLinecap="round"
            strokeLinejoin="round"
            pointerEvents="none"
          />
          {xTicks.map((m, i) => (
            <text
              key={`${m.label}-${i}`}
              x={m.x}
              y={chartHeight + 12}
              textAnchor="middle"
              fontSize="9"
              fill="var(--cogs-text-tertiary, #888)"
            >
              {m.label}
            </text>
          ))}
          {hoveredIndex != null && (
            <g pointerEvents="none">
              <line
                x1={hx}
                x2={hx}
                y1={layout.pad}
                y2={chartHeight - layout.pad}
                stroke="rgba(0,0,0,0.25)"
                strokeWidth={1}
              />
              <circle cx={hx} cy={hy} r={4} fill="#4A67FB" stroke="#fff" strokeWidth={1} />
            </g>
          )}
        </svg>
      </div>
    </>
  );
}
