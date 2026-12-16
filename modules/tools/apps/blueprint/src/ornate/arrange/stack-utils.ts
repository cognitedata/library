import type Konva from "konva";

import { setZIndexClamped } from "../utils/z-index";

/** Helpers shared by arrange and z-order (kept separate to avoid an import cycle). */

export const isSerializable = (node: Konva.Node): boolean => !node.attrs.preventSerialize;

export function serializableChildren(container: Konva.Container): Konva.Node[] {
  return container.getChildren().filter(isSerializable);
}

/** Write `desired` (serializable children, bottom to top) back, leaving other nodes' slots alone. */
export function applySerializableOrder(container: Konva.Container, desired: Konva.Node[]): void {
  const current = [...container.getChildren()];
  const slots: number[] = [];
  current.forEach((c, i) => {
    if (isSerializable(c)) slots.push(i);
  });
  if (slots.length !== desired.length) return;
  const full = [...current];
  slots.forEach((slot, i) => {
    full[slot] = desired[i];
  });
  applyFullOrder(container, full);
}

export function applyFullOrder(container: Konva.Container, desired: Konva.Node[]): void {
  desired.forEach((node, i) => {
    if (container.getChildren()[i] !== node) setZIndexClamped(node, i);
  });
}
