import { requireSdk } from "@/Blueprint/hooks/useQuery/queryUtils";
import { EMPTY_UNIT_CATALOG, type UnitCatalog } from "@/utils/cdf/unit-label";
import { createLogger } from "@/utils/logger";
import { useSDK } from "@/utils/react";
import type { CogniteClient, Unit } from "@cognite/sdk";
import { useQuery } from "@tanstack/react-query";

const log = createLogger("useUnitCatalog");

export const UNIT_CATALOG_QUERY_KEY = ["units", "catalog"] as const;

async function fetchUnitCatalog(client: CogniteClient): Promise<UnitCatalog> {
  const catalog = new Map<string, string>();
  let page = await client.units.list();
  for (;;) {
    for (const unit of page.items as Unit[]) {
      if (typeof unit.externalId === "string" && typeof unit.symbol === "string") {
        catalog.set(unit.externalId, unit.symbol);
      }
    }
    if (!page.next) break;
    page = await page.next();
  }
  return catalog;
}

const catalogByClient = new WeakMap<CogniteClient, Promise<UnitCatalog>>();

/**
 * The Units catalog outside React (agent tools), read once per client. A failed read gives an
 * empty catalog and is tried again next time.
 */
export function loadUnitCatalog(client: CogniteClient): Promise<UnitCatalog> {
  const cached = catalogByClient.get(client);
  if (cached) return cached;
  const pending = fetchUnitCatalog(client).catch((error: unknown) => {
    log.warn("Could not load the units catalog", error);
    catalogByClient.delete(client);
    return EMPTY_UNIT_CATALOG;
  });
  catalogByClient.set(client, pending);
  return pending;
}

/**
 * Units catalog (externalId -> symbol), fetched once per session. While it loads, or when it
 * cannot be read, the map is empty and callers fall back to the unit text they already have.
 */
export function useUnitCatalog(): UnitCatalog {
  const { sdk } = useSDK();
  const query = useQuery({
    queryKey: UNIT_CATALOG_QUERY_KEY,
    queryFn: async () => {
      try {
        return await fetchUnitCatalog(requireSdk(sdk));
      } catch (error) {
        log.warn("Could not load the units catalog", error);
        throw error;
      }
    },
    enabled: !!sdk,
    staleTime: Number.POSITIVE_INFINITY,
    gcTime: Number.POSITIVE_INFINITY,
    retry: 1,
    // Many observers (one per tag list row) must not each re-ask after a failed read.
    retryOnMount: false,
    refetchOnWindowFocus: false,
  });
  return query.data ?? EMPTY_UNIT_CATALOG;
}
