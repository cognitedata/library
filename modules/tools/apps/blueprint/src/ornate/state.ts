import type Konva from "konva";
import { atom } from "recoil";

export const selectedShapesAtom = atom<Konva.Node[]>({
  key: "selectedShapes",
  default: [],
  dangerouslyAllowMutability: true,
});
