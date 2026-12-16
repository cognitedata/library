import {
  AGENT_QUERY_DEFAULT_LIMIT,
  BASE_INSTANCE_COLUMNS,
  CANVAS_ASSET_IN_BATCH,
  type TabularCell,
  chunkArray,
  formatAgentQueryResult,
  parseAgentQueryLimit,
} from "@/Blueprint/agent/agentCompactFormat";
import { blueprintCanvasResourceAllowLists } from "@/Blueprint/agent/canvasShapeScope";
import type { AppSettings } from "@/Blueprint/service/app-settings.service";
import { resolvedAppView } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { OrnateExport } from "@/ornate/ornate";
import {
  type ViewReference,
  assertCDFNode,
  createAndFilter,
  createEqualsFilter,
  createInFilter,
  extractInstanceProps,
} from "@/utils/cdf";
import { matchPropertyName } from "@/utils/cdf/data-sources/resolve-binding";
import { loadViewDefinitions } from "@/utils/cdf/data-sources/view-definitions";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { CogniteClient, FilterDefinition } from "@cognite/sdk";

export type QueryCanvasAssetPropertiesArgs = {
  properties: string[];
  filterProperty?: string;
  filterValue?: string | number | boolean;
  limit?: number;
};

function viewPropertyPath(view: ViewReference, property: string): string[] {
  return [view.space, `${view.externalId}/${view.version}`, property];
}

function cellValue(v: unknown): TabularCell {
  if (v == null) return null;
  if (typeof v === "string" || typeof v === "number" || typeof v === "boolean") return v;
  if (typeof v === "object" && v !== null && "externalId" in v) {
    const o = v as { externalId?: unknown; space?: unknown };
    const eid = o.externalId != null ? String(o.externalId) : "";
    const sp = o.space != null ? String(o.space) : "";
    return sp && eid ? `${sp}:${eid}` : eid || null;
  }
  return JSON.stringify(v);
}

async function listMatchingBatch(
  sdk: CogniteClient,
  view: ViewReference,
  assetIds: string[],
  filterProperty: string | undefined,
  filterValue: string | number | boolean | undefined
): Promise<Array<Record<string, TabularCell>>> {
  const clauses: Record<string, unknown>[] = [createInFilter(["node", "externalId"], assetIds)];
  if (filterProperty?.trim()) {
    clauses.push(
      createEqualsFilter(viewPropertyPath(view, filterProperty.trim()), filterValue ?? "")
    );
  }
  const filter = (
    clauses.length === 1 ? clauses[0]! : createAndFilter(clauses)
  ) as FilterDefinition;

  const rows: Array<Record<string, TabularCell>> = [];
  let cursor: string | undefined;

  do {
    const page = await withDmsLeafRetry("query_canvas_asset_properties.list", () =>
      sdk.instances.list({
        instanceType: "node",
        sources: [{ source: { type: "view", ...view } }],
        filter,
        limit: 1000,
        ...(cursor ? { cursor } : {}),
      })
    );
    for (const node of page.items ?? []) {
      const props = extractInstanceProps<Record<string, unknown>>(assertCDFNode(node), view);
      rows.push({
        space: props.space,
        externalId: props.externalId,
        name: cellValue(props.name),
        description: cellValue(props.description),
        ...Object.fromEntries(
          Object.entries(props).filter(([k]) => !["space", "externalId"].includes(k))
        ),
      });
    }
    cursor = page.nextCursor;
  } while (cursor);

  return rows;
}

export async function queryCanvasAssetProperties(
  args: QueryCanvasAssetPropertiesArgs,
  blueprint: BlueprintDefinition | undefined,
  sdk: CogniteClient,
  appDmConfig: AppSettings,
  liveOrnate?: OrnateExport
): Promise<{ ok: true; text: string; data: unknown[] } | { ok: false; text: string }> {
  const rawProps = args.properties;
  if (!Array.isArray(rawProps) || rawProps.length === 0) {
    return { ok: false, text: "properties must be a non-empty array of DMS property identifiers." };
  }
  if (!blueprint) {
    return { ok: false, text: "No blueprint loaded." };
  }

  const assetView = resolvedAppView(appDmConfig, "Asset");
  if (!assetView.space || !assetView.externalId || !assetView.version) {
    return { ok: false, text: "Asset view is not configured in app settings." };
  }

  const assetIds = blueprintCanvasResourceAllowLists(blueprint, liveOrnate).assetExternalIds;

  if (assetIds.length === 0) {
    const text = formatAgentQueryResult(
      { totalCount: 0, returnedCount: 0, truncated: false, canvasAssetCount: 0 },
      [],
      [...BASE_INSTANCE_COLUMNS, ...rawProps.map((p) => String(p).trim()).filter(Boolean)]
    );
    return { ok: true, text, data: [{ totalCount: 0, returnedCount: 0, truncated: false }] };
  }

  const limit = parseAgentQueryLimit(args.limit, AGENT_QUERY_DEFAULT_LIMIT);
  // Property names are matched against the view's own properties the way rules match theirs
  // (exact, then case-insensitive, then a unique approximate match), so `corrosionrate` finds
  // `corrosionRate`. When the definition can't be read, names are used as given.
  const [definition] = await loadViewDefinitions(sdk, [assetView]).catch(() => []);
  const defined = definition?.properties.map((p) => p.identifier);
  const resolveName = (name: string): string | undefined =>
    defined ? matchPropertyName(name, defined)?.name : name;
  const asked = [...new Set(rawProps.map((p) => String(p).trim()).filter(Boolean))];
  const unknownProperties = asked.filter(
    (p) => !(BASE_INSTANCE_COLUMNS as readonly string[]).includes(p) && !resolveName(p)
  );
  const requestedProps = [
    ...new Set(
      asked.map((p) =>
        (BASE_INSTANCE_COLUMNS as readonly string[]).includes(p) ? p : (resolveName(p) ?? p)
      )
    ),
  ].filter((p) => !unknownProperties.includes(p));
  const columns = [
    ...BASE_INSTANCE_COLUMNS,
    ...requestedProps.filter((p) => !(BASE_INSTANCE_COLUMNS as readonly string[]).includes(p)),
  ];

  const askedFilter = args.filterProperty != null ? String(args.filterProperty).trim() : undefined;
  const filterProperty = askedFilter ? (resolveName(askedFilter) ?? askedFilter) : undefined;
  if (askedFilter && defined && !resolveName(askedFilter)) {
    return {
      ok: false,
      text: `filterProperty "${askedFilter}" is not a property of the Asset view ${assetView.space}/${assetView.externalId}/${assetView.version}.`,
    };
  }
  const filterValue = args.filterValue;

  const batches = chunkArray(assetIds, CANVAS_ASSET_IN_BATCH);
  const allRows: Array<Record<string, TabularCell>> = [];

  for (const batch of batches) {
    const batchRows = await listMatchingBatch(sdk, assetView, batch, filterProperty, filterValue);
    allRows.push(...batchRows);
  }

  const projected = allRows.map((row) => {
    const out: Record<string, TabularCell> = {};
    for (const col of columns) {
      out[col] = cellValue(row[col]);
    }
    return out;
  });

  const totalCount = projected.length;
  const returned = projected.slice(0, limit);
  const truncated = totalCount > returned.length;

  const text = formatAgentQueryResult(
    {
      totalCount,
      returnedCount: returned.length,
      truncated,
      canvasAssetCount: assetIds.length,
      ...(filterProperty ? { filter: `${filterProperty}=${String(filterValue ?? "")}` } : {}),
      ...(unknownProperties.length > 0 ? { unknownProperties: unknownProperties.join(", ") } : {}),
    },
    returned,
    columns
  );

  return {
    ok: true,
    text,
    data: [
      {
        totalCount,
        returnedCount: returned.length,
        truncated,
        columns,
        rows: returned,
        ...(unknownProperties.length > 0 ? { unknownProperties } : {}),
      },
    ],
  };
}
