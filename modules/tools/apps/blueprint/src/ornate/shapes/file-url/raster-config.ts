/**
 * Central tunables for FILE_URL PDF rasterization.
 * Adjust values here to balance load speed, sharpness, and memory.
 */
export const RASTER_CONFIG = {
  /** Floor for any render (crisp when zoomed way out). */
  MIN_RASTER_WIDTH: 1200,
  /** Cap on the fast first-load render (keeps initial paint fast). */
  INITIAL_CAP: 2500,
  /** Cap for the fast / interactive phase. */
  MAX_RASTER_WIDTH: 6000,
  /** Cap for the dwell / crisp phase. */
  MAX_CRISP_RASTER_WIDTH: 14000,
  /** Absolute w×h pixel budget (canvas allocation safety).
   *  40M px ≈ 160 MB RGBA — down from 180M (≈720 MB), which allowed single 14000px crisp
   *  canvases to reach ~577 MB (+ a transient createImageBitmap copy) and OOM the renderer. */
  MAX_RASTER_PIXELS: 40_000_000,
  /** devicePixelRatio multiplier cap. */
  MAX_DPR: 2,

  /** Max raster width for viewport-region detail overlays. */
  DETAIL_MAX_RASTER_WIDTH: 16384,
  /** Pixel budget for detail-region canvases (≈160 MB RGBA at 40M px). */
  DETAIL_MAX_PIXELS: 40_000_000,
  /** Expand detail region beyond viewport by this fraction (reduces re-render on small pans). */
  DETAIL_PADDING_FRAC: 0.5,

  /** Starting / interactive resolution multiplier (× screen device pixels). */
  QUALITY_FAST: 1.1,
  /** Final resolution multiplier once the view is held stable. */
  QUALITY_CRISP: 3.0,

  /** Debounce for fast re-render after zoom / pan. */
  FAST_DEBOUNCE_MS: 120,
  /** Idle time before the crisp upgrade fires. */
  DWELL_MS: 350,

  /** Only re-render when raster width changes by more than this fraction. */
  RERENDER_DELTA: 0.25,
  /** Upgrade when under-resolved by more than this fraction (dwell/crisp path). */
  RERENDER_UPGRADE_DELTA: 0.1,
} as const;

export function getEffectiveDpr(): number {
  if (typeof window === "undefined") return 1;
  return Math.min(window.devicePixelRatio || 1, RASTER_CONFIG.MAX_DPR);
}

/**
 * Device-adaptive raster budgets.
 *
 * The absolute pixel budget + crisp quality are scaled down on weaker machines so a single
 * zoomed-in crisp page can't allocate a canvas (+ its transient createImageBitmap copy) large
 * enough to exhaust a low-RAM / integrated-GPU renderer. Capability is inferred from Chromium's
 * `navigator.deviceMemory`, `performance.memory.jsHeapSizeLimit`, and `hardwareConcurrency`.
 */
export type DeviceRasterTier = "low" | "medium" | "high";

let cachedDeviceTier: DeviceRasterTier | null = null;

/** Read approximate capability signals. Chromium exposes all three; other engines may omit them. */
export function readDeviceCapabilitySignals(): {
  deviceMemoryGb?: number;
  hardwareConcurrency?: number;
  jsHeapLimitMb?: number;
} {
  const nav =
    typeof navigator !== "undefined"
      ? (navigator as Navigator & { deviceMemory?: number })
      : undefined;
  const perfMem =
    typeof performance !== "undefined"
      ? (performance as Performance & { memory?: { jsHeapSizeLimit: number } }).memory
      : undefined;
  return {
    deviceMemoryGb: typeof nav?.deviceMemory === "number" ? nav.deviceMemory : undefined,
    hardwareConcurrency:
      typeof nav?.hardwareConcurrency === "number" ? nav.hardwareConcurrency : undefined,
    jsHeapLimitMb: perfMem ? Math.round(perfMem.jsHeapSizeLimit / 1048576) : undefined,
  };
}

function detectDeviceTier(): DeviceRasterTier {
  const { deviceMemoryGb, hardwareConcurrency, jsHeapLimitMb } = readDeviceCapabilitySignals();

  // Require a memory signal to downgrade. Core count alone is too weak a proxy, and non-Chromium
  // engines / SSR / unit tests expose no memory signal — in that case keep the full baseline
  // rather than degrading quality based on the mere absence of information.
  if (deviceMemoryGb === undefined && jsHeapLimitMb === undefined) return "high";

  let score = 0;
  let signals = 0;
  if (typeof deviceMemoryGb === "number") {
    signals++;
    score += deviceMemoryGb >= 8 ? 2 : deviceMemoryGb >= 4 ? 1 : 0;
  }
  if (typeof jsHeapLimitMb === "number") {
    signals++;
    score += jsHeapLimitMb >= 3500 ? 2 : jsHeapLimitMb >= 2000 ? 1 : 0;
  }
  if (typeof hardwareConcurrency === "number") {
    signals++;
    score += hardwareConcurrency >= 8 ? 2 : hardwareConcurrency >= 4 ? 1 : 0;
  }

  const avg = score / signals;
  if (avg >= 1.5) return "high";
  if (avg >= 0.75) return "medium";
  return "low";
}

/** Cached device tier — hardware capability doesn't change within a session. */
export function getDeviceRasterTier(): DeviceRasterTier {
  if (cachedDeviceTier === null) cachedDeviceTier = detectDeviceTier();
  return cachedDeviceTier;
}

const TIER_PIXEL_BUDGET_MULTIPLIER: Record<DeviceRasterTier, number> = {
  high: 1,
  medium: 0.5,
  low: 0.25,
};

const TIER_CRISP_QUALITY: Record<DeviceRasterTier, number> = {
  high: RASTER_CONFIG.QUALITY_CRISP,
  medium: 2.25,
  low: 1.5,
};

/** Device-adaptive whole-page pixel budget (≈160 MB high / 80 MB medium / 40 MB low, RGBA). */
export function getMaxRasterPixels(): number {
  return Math.round(
    RASTER_CONFIG.MAX_RASTER_PIXELS * TIER_PIXEL_BUDGET_MULTIPLIER[getDeviceRasterTier()]
  );
}

/** Device-adaptive detail-region pixel budget. */
export function getDetailMaxPixels(): number {
  return Math.round(
    RASTER_CONFIG.DETAIL_MAX_PIXELS * TIER_PIXEL_BUDGET_MULTIPLIER[getDeviceRasterTier()]
  );
}

/** Device-adaptive crisp quality multiplier (lower on weaker machines → smaller canvases). */
export function getCrispQuality(): number {
  return TIER_CRISP_QUALITY[getDeviceRasterTier()];
}

export function clampRasterWidth(
  width: number,
  maxWidth: number = RASTER_CONFIG.MAX_RASTER_WIDTH
): number {
  return Math.min(Math.max(RASTER_CONFIG.MIN_RASTER_WIDTH, width), maxWidth);
}

export function computeTargetRasterWidth(
  displayW: number,
  stageScale: number,
  quality: number,
  maxWidth: number = RASTER_CONFIG.MAX_RASTER_WIDTH,
  dpr: number = getEffectiveDpr()
): number {
  return clampRasterWidth(displayW * stageScale * dpr * quality, maxWidth);
}

export function computeDetailRasterWidth(regionWorldW: number, stageScale: number): number {
  return clampRasterWidth(
    regionWorldW * stageScale * getEffectiveDpr() * getCrispQuality(),
    RASTER_CONFIG.DETAIL_MAX_RASTER_WIDTH
  );
}

export function isWholePageCrispSaturated(displayW: number, stageScale: number): boolean {
  const raw = displayW * stageScale * getEffectiveDpr() * getCrispQuality();
  return raw >= RASTER_CONFIG.MAX_CRISP_RASTER_WIDTH;
}

export function shouldRerenderRaster(currentWidth: number, targetWidth: number): boolean {
  if (currentWidth <= 0) return true;
  const ratio = targetWidth / currentWidth;
  if (ratio >= 1 + RASTER_CONFIG.RERENDER_UPGRADE_DELTA) return true;
  if (ratio <= 1 / (1 + RASTER_CONFIG.RERENDER_DELTA)) return true;
  return false;
}

/** Lower initial cap when many background files load together (memory). */
export function initialCapForBackgroundFileCount(fileCount: number): number {
  if (fileCount <= 4) return RASTER_CONFIG.INITIAL_CAP;
  if (fileCount <= 8) return 1800;
  if (fileCount <= 12) return 1400;
  return 1200;
}
