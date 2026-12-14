import { type ClassValue, clsx } from "clsx";
import { twMerge } from "tailwind-merge";
import { LAYERS } from "./layers";

// Style scope configuration for portal containers
const styleScope = {
  styleScope: "eos-style-scope",
  portalContainer: "eos-portal-container",
};

let portalContainer: HTMLElement | null = null;
let tooltipContainer: HTMLElement | null = null;

/** Menus and selects: above cards, drawers and modals (LAYERS.popup). */
const PORTAL_Z_INDEX = String(LAYERS.popup);
/** Tooltips: above menus, so a tooltip is never covered by the menu it sits next to. */
const TOOLTIP_Z_INDEX = String(LAYERS.tooltip);
const TOOLTIP_CONTAINER_ID = "eos-tooltip-container";

/**
 * Utility function to merge Tailwind CSS classes.
 * Combines clsx for conditional classes and tailwind-merge for deduplication.
 */
export function cn(...inputs: ClassValue[]): string {
  return twMerge(clsx(inputs));
}

/**
 * Converts a slug string to PascalCase.
 * @example "my-component" -> "MyComponent"
 */
export function slugToPascalCase(slug: string): string {
  return slug
    .split("-")
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join("");
}

/**
 * Gets or creates the portal container for Radix UI components.
 * Container is created in document.body to avoid positioning issues
 * from the shell app's container query context.
 * The result is cached to avoid side effects on subsequent calls during React renders.
 */
export const getPortalContainer = (): HTMLElement | undefined => {
  if (typeof window === "undefined") {
    return undefined;
  }

  let container = portalContainer ?? document.getElementById(styleScope.portalContainer);

  if (!container) {
    container = document.createElement("div");
    container.id = styleScope.portalContainer;
    container.className = styleScope.styleScope;
    document.body.appendChild(container);
  }

  container.style.position = "fixed";
  container.style.zIndex = PORTAL_Z_INDEX;

  portalContainer = container;
  return container;
};

/**
 * The portal container for every tooltip (Cogs and Radix), one layer above menus. It carries the
 * same style scope as the menu container, so design-system styles apply inside tooltips too.
 */
export const getTooltipContainer = (): HTMLElement | undefined => {
  if (typeof window === "undefined") {
    return undefined;
  }

  // A cached container that left the document (tests reset the body) is replaced.
  let container =
    (tooltipContainer?.isConnected ? tooltipContainer : null) ??
    document.getElementById(TOOLTIP_CONTAINER_ID);

  if (!container) {
    container = document.createElement("div");
    container.id = TOOLTIP_CONTAINER_ID;
    container.className = styleScope.styleScope;
    document.body.appendChild(container);
  }

  // Full-viewport and click-through: a shrink-wrapped fixed box made the popper wrap to min-content.
  container.style.position = "fixed";
  container.style.inset = "0";
  container.style.pointerEvents = "none";
  container.style.zIndex = TOOLTIP_Z_INDEX;

  tooltipContainer = container;
  return container;
};
