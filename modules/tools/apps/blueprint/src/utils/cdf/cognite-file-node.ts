import { getCdmSpace } from "@/utils/cdf/cdm-views";
/**
 * The one place that writes CogniteFile nodes.
 *
 * A CogniteFile is written in two steps: the node (only the properties a client may set), then its
 * content through `/files/uploadlink`, addressed by the node's instanceId. CDF sets `isUploaded`,
 * `uploadedTime` and the directory fields itself; writing them is refused (403 on the CogniteFile
 * container), so they are never sent. CDF also cleans up file nodes that never get content.
 */

import type {
  CogniteClient,
  DirectRelationReference,
  EdgeOrNodeData,
  PropertyValueGroupV3,
  SlimNodeAndEdgeCollectionResponse,
} from "@cognite/sdk";

export const COGNITE_FILE_SOURCE = {
  type: "view",
  space: getCdmSpace(),
  externalId: "CogniteFile",
  version: "v1",
} as const;

/** Set by CDF; a write of any of these is refused. */
export const SYSTEM_MANAGED_FILE_PROPERTIES = [
  "isUploaded",
  "uploadedTime",
  "path",
  "root",
  "pathLastUpdatedTime",
] as const;

/** CogniteFile properties a client may write. */
export type WritableCogniteFileProperties = {
  name: string;
  mimeType?: string;
  description?: string;
  tags?: string[];
  aliases?: string[];
  sourceId?: string;
  sourceContext?: string;
  source?: DirectRelationReference;
  sourceCreatedTime?: string;
  sourceUpdatedTime?: string;
  sourceCreatedUser?: string;
  sourceUpdatedUser?: string;
  directory?: string;
  category?: DirectRelationReference;
  assets?: DirectRelationReference[];
};

const WRITABLE_KEYS: readonly (keyof WritableCogniteFileProperties)[] = [
  "name",
  "mimeType",
  "description",
  "tags",
  "aliases",
  "sourceId",
  "sourceContext",
  "source",
  "sourceCreatedTime",
  "sourceUpdatedTime",
  "sourceCreatedUser",
  "sourceUpdatedUser",
  "directory",
  "category",
  "assets",
];

/** Keeps only writable, defined properties (callers may pass objects read back from CDF). */
export function writableFileProperties(
  properties: WritableCogniteFileProperties
): PropertyValueGroupV3 {
  const input = properties as PropertyValueGroupV3;
  const out: PropertyValueGroupV3 = {};
  for (const key of WRITABLE_KEYS) {
    if (input[key] !== undefined) out[key] = input[key];
  }
  return out;
}

export type FileNodeId = { space: string; externalId: string };

/**
 * Creates or updates a CogniteFile node. `extraSources` are other views written in the same
 * request (for example a view that implements CogniteFile); they must not target `cdf_cdm`.
 */
export function upsertCogniteFileNode(
  client: CogniteClient,
  node: FileNodeId,
  properties: WritableCogniteFileProperties,
  options: { extraSources?: EdgeOrNodeData[]; autoCreateDirectRelations?: boolean } = {}
): Promise<SlimNodeAndEdgeCollectionResponse> {
  const extraSources = options.extraSources ?? [];
  if (extraSources.some((entry) => entry.source.space === COGNITE_FILE_SOURCE.space)) {
    throw new Error("Write CogniteFile properties through the file properties argument");
  }
  return client.instances.upsert({
    ...(options.autoCreateDirectRelations !== undefined
      ? { autoCreateDirectRelations: options.autoCreateDirectRelations }
      : {}),
    items: [
      {
        instanceType: "node",
        space: node.space,
        externalId: node.externalId,
        sources: [
          { source: COGNITE_FILE_SOURCE, properties: writableFileProperties(properties) },
          ...extraSources,
        ],
      },
    ],
  });
}

type UploadLinkResponse = { items?: { uploadUrl?: string }[] };

/**
 * Puts content on an existing CogniteFile node through its upload link. `retry` wraps the
 * upload link request (the PUT to the signed URL is not retried).
 */
export async function uploadCogniteFileContent(
  client: CogniteClient,
  node: FileNodeId,
  content: ArrayBuffer | Blob | string,
  mimeType: string,
  retry: <T>(work: () => Promise<T>) => Promise<T> = (work) => work()
): Promise<void> {
  const instanceId = { space: node.space, externalId: node.externalId };
  const response = await retry(() =>
    client.post<UploadLinkResponse>(`/api/v1/projects/${client.project}/files/uploadlink`, {
      data: { items: [{ instanceId }] },
    })
  );
  const uploadUrl = response.data.items?.[0]?.uploadUrl;
  if (!uploadUrl) throw new Error(`No upload link for file ${node.space}/${node.externalId}`);
  const body = content instanceof Blob ? content : new Blob([content], { type: mimeType });
  const put = await fetch(uploadUrl, {
    method: "PUT",
    headers: { "Content-Type": mimeType },
    body,
  });
  if (!put.ok) {
    throw Object.assign(new Error(`File upload failed: ${put.status}`), { status: put.status });
  }
}
