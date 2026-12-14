import Konva from "konva";

import { createLogger } from "@/utils/logger";

import type { OrnateShapeObject } from "../ornate";

import type { OrnateImageConfig } from "./image";
import { Image } from "./image";
import { withRepairedShapeSize } from "./size-repair";

import type { OrnateFileURLConfig } from ".";
import { Circle, FileURL, Line, Rect, Text } from ".";

const log = createLogger("to-konva");

export const toKonva = (
  saved: OrnateShapeObject,
  shapeSpecifics?: {
    fileUrl?: Partial<OrnateFileURLConfig>;
  }
): Konva.Shape | Konva.Group => {
  // A saved size that would leave the shape invisible is repaired on the way in.
  const attrs = withRepairedShapeSize(saved.attrs);
  const obj = attrs === saved.attrs ? saved : { ...saved, attrs };
  const { type } = obj.attrs;

  switch (type) {
    case "CIRCLE":
      return new Circle(obj.attrs).shape;

    case "LINE":
      return new Line(obj.attrs).shape;

    case "RECT":
      return new Rect(obj.attrs).shape;

    case "TEXT":
      return new Text(obj.attrs).shape;

    case "IMAGE":
      return new Image(obj.attrs as OrnateImageConfig).shape;

    case "FILE_URL":
      if (!shapeSpecifics?.fileUrl)
        throw new Error("File URL shape requirements not met, cannot reload");
      return new FileURL({
        ...(obj.attrs as OrnateFileURLConfig),
        ...shapeSpecifics.fileUrl,
      }).shape;

    case "GROUP": {
      // A sheet's wrapper group is never lockable (the sheet itself is); a lock saved on one by
      // an earlier bug froze everything on the sheet with no way to undo it.
      const { locked: _staleLock, ...groupAttrs } = obj.attrs;
      const group = new Konva.Group(obj.attrs.wrapsFileId ? groupAttrs : obj.attrs);

      if (obj.children.length > 0) {
        group.add(...obj.children.map((c) => toKonva(c, shapeSpecifics)));
      }

      return group;
    }
    default:
      log.warn("Invalid shape with no type:", obj);
      return new Rect({
        ...obj.attrs,
        type: "RECT",
      }).shape;
  }
};
