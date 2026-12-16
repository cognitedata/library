import { getFileFromCDF } from "@/ornate/shapes/file-url/cdf";
import { sheetCopyView } from "@/ornate/shapes/file-url/sheet-copy-view";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { uploadCogniteFileContent, upsertCogniteFileNode } from "@/utils/cdf/cognite-file-node";
import { getHttpStatus, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import type { CogniteClient } from "@cognite/sdk";
import { v5 } from "uuid";

type Ref = Pick<InstanceReference, "space" | "externalId">;
const refId = ({ space, externalId }: Ref) => ({ space, externalId });
const revision = (id: string) => /^(.*)(_Rev)(\d+|[a-z]+)(\.[^./]+)?$/i.exec(id);
function laterRevision(candidate: string, current: string) {
  if (/^\d+$/.test(current)) return /^\d+$/.test(candidate) && BigInt(candidate) > BigInt(current);
  return (
    /^[a-z]+$/i.test(candidate) &&
    (candidate.length > current.length ||
      (candidate.length === current.length && candidate.toUpperCase() > current.toUpperCase()))
  );
}
const fileView = {
  type: "view",
  space: getCdmSpace(),
  externalId: "CogniteFile",
  version: "v1",
} as const;

export async function readSource(client: CogniteClient, reference: InstanceReference) {
  try {
    const [file] = await withDmsLeafRetry("sheet file metadata", () =>
      client.files.retrieve([{ instanceId: refId(reference) }], { ignoreUnknownIds: true })
    );
    if (!file) return undefined;
    if (!file.uploaded) throw new Error("File not uploaded");
    const uploadedTime = file.uploadedTime ? new Date(file.uploadedTime).toISOString() : undefined;
    return {
      reference,
      fileId: file.id,
      name: file.name,
      mimeType: file.mimeType ?? "application/pdf",
      uploadedTime,
      version: JSON.stringify([revision(reference.externalId)?.[3] ?? null, uploadedTime ?? null]),
    };
  } catch (error) {
    if (getHttpStatus(error) === 404) return undefined;
    throw error;
  }
}
export type SourceVersion = NonNullable<Awaited<ReturnType<typeof readSource>>>;

/** Re-upload ordering must not roll a sheet back when metadata reads lag. */
export function newerUpload(source: SourceVersion, saved: string): boolean {
  if (!source.uploadedTime || source.version === saved) return false;
  try {
    const marker: unknown = JSON.parse(saved);
    return (
      Array.isArray(marker) &&
      (marker[1] === null ||
        (typeof marker[1] === "string" && Date.parse(source.uploadedTime) > Date.parse(marker[1])))
    );
  } catch {
    return false;
  }
}

export async function latestSource(client: CogniteClient, current: SourceVersion) {
  const { reference } = current;
  const match = revision(reference.externalId);
  if (!match) return current;
  let best = match[3];
  let newest = reference.externalId;
  let cursor: string | undefined;
  do {
    const page = await withDmsLeafRetry("sheet revision lookup", () =>
      client.instances.list({
        instanceType: "node",
        sources: [{ source: fileView }],
        filter: {
          and: [
            { equals: { property: ["node", "space"], value: reference.space } },
            { prefix: { property: ["node", "externalId"], value: match[1] + match[2] } },
            { equals: { property: [fileView.space, "CogniteFile/v1", "isUploaded"], value: true } },
          ],
        },
        limit: 1000,
        cursor,
      })
    );
    for (const { externalId } of page.items) {
      const candidate = revision(externalId);
      if (
        candidate &&
        candidate[1] === match[1] &&
        candidate[4]?.toLowerCase() === match[4]?.toLowerCase() &&
        laterRevision(candidate[3], best)
      ) {
        best = candidate[3];
        newest = externalId;
      }
    }
    cursor = page.nextCursor;
  } while (cursor);
  return newest === reference.externalId
    ? current
    : ((await readSource(client, {
        ...reference,
        externalId: newest,
        id: undefined,
      })) ?? current);
}

export function copyReference(source: SourceVersion): InstanceReference {
  const key = JSON.stringify([source.reference.space, source.reference.externalId, source.version]);
  return {
    space: sheetCopyView.space,
    externalId: `sheet-copy-${v5(key, "49efdaa5-9167-4af8-a8bc-4e16aa6eeb01")}`,
    view: sheetCopyView,
  };
}

const COPIES_DENIED_MESSAGE = "Sheet copies are not permitted for this user";

/** At most this many copies are downloaded and uploaded at once. */
export const MAX_CONCURRENT_COPIES = 2;
let activeCopies = 0;
const waitingCopies: (() => void)[] = [];

async function withCopySlot<T>(work: () => Promise<T>): Promise<T> {
  if (activeCopies >= MAX_CONCURRENT_COPIES) {
    await new Promise<void>((resolve) => waitingCopies.push(resolve));
  } else {
    activeCopies++;
  }
  try {
    return await work();
  } finally {
    const next = waitingCopies.shift();
    if (next) next();
    else activeCopies--;
  }
}

/** Clients whose copies were refused for permission: no more tries this session. */
const deniedClients = new WeakSet<CogniteClient>();

export function sheetCopiesDenied(client: CogniteClient): boolean {
  return deniedClients.has(client);
}

const pending = new WeakMap<CogniteClient, Map<string, Promise<InstanceReference>>>();

const copyKey = (copy: InstanceReference) => ({ instanceId: refId(copy) });

/** Content uploaded to the copy's CogniteFile node (a classic file of the same name is another file). */
export async function copyContentUploaded(client: CogniteClient, copy: InstanceReference) {
  const [file] = await withDmsLeafRetry("lookup sheet copy", () =>
    client.files.retrieve([copyKey(copy)], { ignoreUnknownIds: true })
  );
  return Boolean(file?.uploaded);
}

function upsertCopyNode(
  client: CogniteClient,
  source: SourceVersion,
  copy: InstanceReference,
  withCopyProperties: boolean
) {
  return withDmsLeafRetry("create sheet copy", () =>
    upsertCogniteFileNode(
      client,
      refId(copy),
      { name: source.name, mimeType: source.mimeType, sourceId: copy.externalId },
      {
        autoCreateDirectRelations: false,
        extraSources: withCopyProperties
          ? [
              {
                source: sheetCopyView,
                properties: {
                  sourceFile: refId(source.reference),
                  sourceVersion: source.version,
                  ...(source.uploadedTime ? { sourceUploadedTime: source.uploadedTime } : {}),
                },
              },
            ]
          : [],
      }
    )
  );
}

/** Puts the bytes on the existing CogniteFile node through its upload link (addressed by instanceId). */
function uploadContent(
  client: CogniteClient,
  copy: InstanceReference,
  data: ArrayBuffer,
  mimeType: string
) {
  return uploadCogniteFileContent(client, refId(copy), data, mimeType, (work) =>
    withDmsLeafRetry("sheet copy upload link", work)
  );
}

/**
 * Order: CogniteFile node, then its content, then the BlueprintSheetCopy properties. A copy is only
 * done once the node has content AND the copy properties, so a node left without content by an
 * interrupted run (or by the older classic upload) is repaired on the next try.
 */
async function createCopy(client: CogniteClient, source: SourceVersion, copy: InstanceReference) {
  if (!(await copyContentUploaded(client, copy))) {
    const data = await getFileFromCDF(client)(
      {
        id: copy.externalId,
        type: "FILE_URL",
        fileReference: source.reference,
        getURLFunc: getFileFromCDF(client),
      },
      source.version
    );
    if (
      typeof data === "string" ||
      (await readSource(client, source.reference))?.version !== source.version
    )
      throw new Error("Source version changed during copy");
    await upsertCopyNode(client, source, copy, false);
    await uploadContent(client, copy, data, source.mimeType);
  } else {
    const snapshot = await withDmsLeafRetry("lookup sheet copy metadata", () =>
      client.instances.retrieve({
        items: [{ instanceType: "node", ...refId(copy) }],
        sources: [{ source: sheetCopyView }],
      })
    );
    if (snapshot.items.length) return copy;
  }
  await upsertCopyNode(client, source, copy, true);
  return copy;
}

export function ensureSheetCopy(client: CogniteClient, source: SourceVersion) {
  if (deniedClients.has(client)) return Promise.reject(new Error(COPIES_DENIED_MESSAGE));
  let requests = pending.get(client);
  if (!requests) {
    requests = new Map();
    pending.set(client, requests);
  }
  const copy = copyReference(source);
  const previous = requests.get(copy.externalId);
  if (previous) return previous;
  const work = withCopySlot(() => {
    if (deniedClients.has(client)) throw new Error(COPIES_DENIED_MESSAGE);
    return createCopy(client, source, copy);
  })
    .catch((error: unknown) => {
      const status = getHttpStatus(error);
      if (status === 401 || status === 403) deniedClients.add(client);
      throw error;
    })
    .finally(() => requests.delete(copy.externalId));
  requests.set(copy.externalId, work);
  return work;
}
