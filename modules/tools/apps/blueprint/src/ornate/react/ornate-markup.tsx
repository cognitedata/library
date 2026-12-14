import type Konva from "konva";
import { useCallback, useContext, useEffect, useRef, useState } from "react";

import { createLogger } from "@/utils/logger";

import { OrnateContext } from "./ornate.context";
import { useCanvasRedraw } from "./use-canvas-redraw";

const log = createLogger("OrnateMarkup");

export type OrnateMarkupProps = {
  shapeId: string;
  component: React.ReactNode;
  placement?:
    | "TOP-LEFT"
    | "TOP"
    | "TOP-RIGHT"
    | "BOTTOM-LEFT"
    | "BOTTOM"
    | "BOTTOM-RIGHT"
    | "LEFT"
    | "RIGHT"
    | "CENTER";
};

export const OrnateMarkup = ({ shapeId, component, placement = "TOP" }: OrnateMarkupProps) => {
  const { ornateInstance } = useContext(OrnateContext);
  const [position, setPosition] = useState<[number, number]>();
  const nodeRef = useRef<Konva.Node | null>(null);

  const updatePosition = useCallback(() => {
    if (!nodeRef.current) return;

    if (nodeRef.current.parent === null) {
      // This node has been removed! Try to find it again
      const node = ornateInstance?.stage.findOne(`#${shapeId}`);

      if (!node) {
        log.warn("Node no longer exists");
        setPosition((prev) => (prev?.[0] === -9999 && prev[1] === -9999 ? prev : [-9999, -9999]));
        return;
      }
      nodeRef.current = node;
    }

    const box = nodeRef.current.getClientRect();
    let x = box.x + box.width / 2;
    let y = box.y + box.height / 2;
    if (placement.includes("TOP")) {
      y = box.y;
    }
    if (placement.includes("BOTTOM")) {
      y = box.y + box.height;
    }

    if (placement.includes("LEFT")) {
      x = box.x;
    }
    if (placement.includes("RIGHT")) {
      x = box.x + box.width;
    }

    setPosition((prev) => (prev && prev[0] === x && prev[1] === y ? prev : [x, y]));
  }, [ornateInstance?.stage, placement, shapeId]);

  useEffect(() => {
    if (!ornateInstance?.stage) return;
    const node = ornateInstance.stage.findOne(`#${shapeId}`);

    if (node) {
      nodeRef.current = node;
      updatePosition();
    }
  }, [shapeId, ornateInstance?.stage, updatePosition]);

  useCanvasRedraw(ornateInstance, updatePosition);

  if (!position) {
    return null;
  }

  return (
    <div
      style={{
        transform: `translate(${position[0]}px, ${position[1]}px) translate(-50%, -50%)`,
        position: "absolute",
        top: 0,
        left: 0,
      }}
    >
      {component}
    </div>
  );
};
