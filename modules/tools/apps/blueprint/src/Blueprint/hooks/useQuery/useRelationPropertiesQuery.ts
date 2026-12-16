import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import {
  type PropertyCategory,
  categorizeViewProperty,
} from "@/Blueprint/utils/view-property-category";
import { createLogger } from "@/utils/logger";
import { useQuery } from "@tanstack/react-query";

const log = createLogger("useRelationPropertiesQuery");

export type { PropertyCategory } from "@/Blueprint/utils/view-property-category";

export type ReverseRelationInfo = {
  space: string;
  externalId: string;
  version: string;
  property: string;
};

export type ViewPropertyWithCategory = {
  identifier: string;
  dmDisplayName?: string;
  category: PropertyCategory;
  /** For direct relations: the target view reference */
  targetView?: { space: string; externalId: string; version: string };
  /** For reverse direct relations: the source view and property that points back */
  reverseInfo?: ReverseRelationInfo;
};

function categorizeProperty(def: unknown): PropertyCategory {
  return categorizeViewProperty(def);
}

function extractTargetView(
  def: unknown
): { space: string; externalId: string; version: string } | undefined {
  if (!def || typeof def !== "object") return undefined;

  const d = def as Record<string, unknown>;

  // DMS SDK format: type is an object { type: "direct", source: ViewReference }
  if (typeof d.type === "object" && d.type !== null) {
    const t = d.type as Record<string, unknown>;
    if (t.type === "direct" && typeof t.source === "object" && t.source !== null) {
      const s = t.source as Record<string, unknown>;
      if (
        typeof s.space === "string" &&
        typeof s.externalId === "string" &&
        typeof s.version === "string"
      ) {
        return { space: s.space, externalId: s.externalId, version: s.version };
      }
    }
  }

  // Legacy flat format: type === "direct" and target holds the view ref
  if (d.type === "direct" && d.target) {
    const t = d.target as Record<string, unknown>;
    if (
      typeof t.space === "string" &&
      typeof t.externalId === "string" &&
      typeof t.version === "string"
    ) {
      return { space: t.space, externalId: t.externalId, version: t.version };
    }
  }

  return undefined;
}

function extractReverseInfo(def: unknown): ReverseRelationInfo | undefined {
  if (!def || typeof def !== "object") return undefined;

  const d = def as Record<string, unknown>;

  // DMS SDK format: connectionType + through: { source: ViewReference, identifier: string }
  if (
    (d.connectionType === "single_reverse_direct_relation" ||
      d.connectionType === "multi_reverse_direct_relation") &&
    typeof d.through === "object" &&
    d.through !== null
  ) {
    const through = d.through as Record<string, unknown>;
    if (typeof through.source === "object" && through.source !== null) {
      const src = through.source as Record<string, unknown>;
      if (
        typeof src.space === "string" &&
        typeof src.externalId === "string" &&
        typeof src.version === "string" &&
        typeof through.identifier === "string"
      ) {
        return {
          space: src.space,
          externalId: src.externalId,
          version: src.version,
          property: through.identifier,
        };
      }
    }
  }

  // Legacy fallback: reverse/reverseOf with flat structure
  const src = d.reverse ?? d.reverseOf;
  if (src && typeof src === "object") {
    const s = src as Record<string, unknown>;
    if (
      typeof s.space === "string" &&
      typeof s.externalId === "string" &&
      typeof s.version === "string" &&
      typeof s.property === "string"
    ) {
      return { space: s.space, externalId: s.externalId, version: s.version, property: s.property };
    }
  }

  return undefined;
}

function readDmPropertyDisplayName(def: unknown): string | undefined {
  if (!def || typeof def !== "object") return undefined;
  const n = (def as { name?: unknown }).name;
  if (typeof n !== "string") return undefined;
  const t = n.trim();
  return t.length > 0 ? t : undefined;
}

/**
 * Fetch and categorize properties from a view as scalar or relation types.
 * Used in rule configuration to surface relation properties distinctly from scalar properties.
 */
export const useRelationPropertiesQuery = (space: string, externalId: string, version: string) => {
  const { client } = useServiceContext();

  return useQuery({
    queryKey: ["view-properties-categorized", space, externalId, version],
    queryFn: async (): Promise<ViewPropertyWithCategory[]> => {
      if (!space || !externalId || !version) {
        return [];
      }

      log.debug(`Fetching categorized properties for ${space}/${externalId}/${version}`);
      try {
        const views = await client.views.retrieve(
          [
            {
              space,
              externalId,
              version,
            },
          ],
          { includeInheritedProperties: true }
        );

        const view = views.items[0];
        if (!view?.properties) {
          log.warn(`View ${space}/${externalId}/${version} returned no properties`);
          return [];
        }

        const options: ViewPropertyWithCategory[] = Object.entries(view.properties).map(
          ([identifier, def]) => ({
            identifier,
            dmDisplayName: readDmPropertyDisplayName(def),
            category: categorizeProperty(def),
            targetView: extractTargetView(def),
            reverseInfo: extractReverseInfo(def),
          })
        );

        log.debug(
          `${space}/${externalId}/${version}: ${options.length} properties (scalar: ${options.filter((o) => o.category === "scalar").length}, relations: ${options.filter((o) => o.category !== "scalar").length})`
        );

        return options.sort((a, b) => a.identifier.localeCompare(b.identifier));
      } catch (error) {
        // Thrown, not cached as "no properties": cards show the error with Retry.
        log.warn(`Failed to fetch ${space}/${externalId}/${version}:`, error);
        throw error;
      }
    },
    enabled: Boolean(client && space && externalId && version),
    staleTime: 5 * 60 * 1000, // 5 minutes
    retry: 1,
  });
};
