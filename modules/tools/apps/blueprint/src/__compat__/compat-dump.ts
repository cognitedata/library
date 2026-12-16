import { collapseIndices, diffShapeTrees } from "./compat-analysis";
import type { DeleteItem, RunResult, SaveCapture, UpsertItem } from "./compat-run";

/**
 * What one version of the code would write for a blueprint, in a form two versions can be
 * compared by (`COMPAT_VERSION` names the version, e.g. 1.1.0 in the baseline checkout).
 * Dumps hold customer data: they go to the report directory, never into the repo.
 */
export type PayloadDump = {
  version: string;
  externalId: string;
  /** `save(toSave, { forceFullSave: true })`: every item the blueprint is made of. */
  fullUpserts: UpsertItem[];
  fullDeletes: DeleteItem[];
  fullError?: SaveCapture["error"];
  /** `save(toSave)`: what an unchanged blueprint writes (dirty against the load baseline). */
  dirtyUpsertKeys: string[];
  dirtyDeletes: DeleteItem[];
  dirtyError?: SaveCapture["error"];
  /** Loaded shapes against exported shapes: `shapeId|kind|className/type|path`. */
  shapeChanges: string[];
};

export function shapeChangeSignatures(run: RunResult): string[] {
  return diffShapeTrees(run.loaded.ornateShapes as never, run.toSave.ornateShapes as never).flatMap(
    (d) =>
      d.kind === "changed"
        ? d.diffs.map(
            (x) => `${d.id}|${x.kind}|${d.className}/${String(d.type)}|${collapseIndices(x.path)}`
          )
        : [`${d.id}|${d.kind}|${d.className}/${String(d.type)}|`]
  );
}

export function buildPayloadDump(version: string, run: RunResult): PayloadDump {
  return {
    version,
    externalId: run.externalId,
    fullUpserts: run.fullSave.upserts,
    fullDeletes: run.fullSave.deletes,
    ...(run.fullSave.error ? { fullError: run.fullSave.error } : {}),
    dirtyUpsertKeys: run.save.upserts.map((i) => `${i.space}:${i.externalId}`),
    dirtyDeletes: run.save.deletes,
    ...(run.save.error ? { dirtyError: run.save.error } : {}),
    shapeChanges: shapeChangeSignatures(run),
  };
}
