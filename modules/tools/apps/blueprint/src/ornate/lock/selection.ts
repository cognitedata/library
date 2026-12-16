import type Konva from "konva";
import type { CogniteOrnate } from "../ornate";
import { isUserHidden } from "../visibility";
import { attachmentSheet, buildNodeIndex, hostAmong, lockedHost } from "./frozen";

export const NOT_LOCKABLE_REASON = "Attach to a sheet to lock";

const isDrawingsWrapper = (node: Konva.Node) =>
  node.attrs.type === "GROUP" && !!node.attrs.wrapsFileId;

export function selectionLock(ornate: Pick<CogniteOrnate, "layers">, nodes: readonly Konva.Node[]) {
  const index = buildNodeIndex(ornate);
  const eligible: Konva.Node[] = [];
  const orphanLocks: Konva.Node[] = [];
  let inheritedReason: string | undefined;
  for (const node of nodes) {
    if (isUserHidden(node)) continue;
    if (isDrawingsWrapper(node)) {
      // A sheet's tool wrapper is bookkeeping: locking it would freeze the sheet's drawings
      // without the sheet. Only a stale lock on it can be cleared.
      if (node.attrs.locked === true) orphanLocks.push(node);
      continue;
    }
    const host = lockedHost(node, index);
    if (host) {
      inheritedReason = host.attrs.type === "FILE_URL" ? "Sheet is locked" : "Host is locked";
    } else if (attachmentSheet(node, index)) {
      eligible.push(node);
    } else if (node.attrs.locked === true) {
      // Detaching a host can leave a locked chip with no sheet. Always allow unlocking it.
      orphanLocks.push(node);
    }
  }
  // A sheet in the selection already freezes what is on it: no hidden per-item lock beside it.
  const chosen = new Set(eligible);
  const toLock = eligible.filter((n) => !hostAmong(n, index, chosen));
  if (toLock.every((n) => n.attrs.locked === true)) toLock.push(...orphanLocks);
  const unlock = toLock.length ? toLock.every((n) => n.attrs.locked === true) : !!inheritedReason;
  return {
    eligible: toLock,
    unlock,
    reason: toLock.length ? undefined : (inheritedReason ?? NOT_LOCKABLE_REASON),
  };
}
