import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { createLogger } from "@/utils/logger";
import { useQuery } from "@tanstack/react-query";

const log = createLogger("useViewPropertiesQuery");

/** Property id used in rules; optional `name` comes from the view definition in DMS only. */
export type ViewPropertyOption = {
  identifier: string;
  dmDisplayName?: string;
};

function readDmPropertyDisplayName(def: unknown): string | undefined {
  if (!def || typeof def !== "object") return undefined;
  const n = (def as { name?: unknown }).name;
  if (typeof n !== "string") return undefined;
  const t = n.trim();
  return t.length > 0 ? t : undefined;
}

export const useViewPropertiesQuery = (space: string, externalId: string, version: string) => {
  // Use root `client` (available as soon as Dune auth is ready). `blueprintService`
  // is created only after async user resolution; using it here caused an empty
  // first fetch that was cached for staleTime, so the property list never appeared.
  const { client } = useServiceContext();

  return useQuery({
    queryKey: ["view-properties", "with-dm-names", space, externalId, version],
    queryFn: async (): Promise<ViewPropertyOption[]> => {
      if (!space || !externalId || !version) {
        return [];
      }

      log.debug(`Fetching ${space}/${externalId}/${version}`);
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

        const options: ViewPropertyOption[] = Object.entries(view.properties).map(
          ([identifier, def]) => ({
            identifier,
            dmDisplayName: readDmPropertyDisplayName(def),
          })
        );

        log.debug(`${space}/${externalId}/${version}: ${options.length} properties`);
        return options.sort((a, b) => a.identifier.localeCompare(b.identifier));
      } catch (error) {
        log.warn(`Failed to fetch ${space}/${externalId}/${version}:`, error);
        return [];
      }
    },
    enabled: Boolean(client && space && externalId && version),
    staleTime: 5 * 60 * 1000, // 5 minutes
    retry: 1,
  });
};
