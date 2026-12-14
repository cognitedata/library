import type { Node } from "konva/lib/Node";
import { useEffect, useMemo, useRef, useState } from "react";

import { CogniteOrnate } from "../ornate";
import type { OrnateShapeConfig, Shape } from "../shapes";
import type { ToolType } from "../tools";

import type { OrnateContextMenuProps } from "./components";
import { ContextMenu } from "./components";
import { OrnateContext } from "./ornate.context";

export type CogniteOrnateProps = {
  shapes?: Shape<OrnateShapeConfig>[];
  children?: React.ReactElement | React.ReactElement[];
  activeTool?: ToolType;
  id?: string;
  readOnly?: boolean;
  onReady?: (instance: CogniteOrnate) => void;
  onShapesReady?: (instance: CogniteOrnate) => void;
  contextMenuProps?: Omit<OrnateContextMenuProps, "instance">;
};

export const Ornate = ({
  shapes,
  onReady,
  onShapesReady,
  activeTool = "HAND",
  readOnly = false,
  children,
  id = "cognite-ornate",
  contextMenuProps,
}: CogniteOrnateProps) => {
  const ornate = useRef<CogniteOrnate | null>(null);
  const [isReady, setIsReady] = useState(false);

  // Use refs for shape tracking to avoid re-renders
  const addedShapesRef = useRef<{ [id: string]: Shape<OrnateShapeConfig> }>({});
  const onShapesReadyRef = useRef(onShapesReady);
  const shapesReadyCalledRef = useRef(false);

  // Keep onShapesReady ref updated
  useEffect(() => {
    onShapesReadyRef.current = onShapesReady;
  }, [onShapesReady]);

  useEffect(() => {
    if (ornate.current) return;
    ornate.current = new CogniteOrnate({
      container: `#${id}`,
      defaultTool: activeTool,
      readOnly,
    });

    setIsReady(true);
    if (onReady) {
      onReady(ornate.current);
    }

    return () => {
      ornate.current?.destroy();
      ornate.current = null;
      setIsReady(false);
    };
  }, []);

  // Handle shapes changes - use ref to track added shapes to avoid re-renders
  useEffect(() => {
    if (!isReady) return;
    if (!shapes) return;
    if (!ornate.current) return;

    const prevAddedShapes = addedShapesRef.current;

    // Add new shapes
    const shapesToAdd = shapes.filter((shape) => !prevAddedShapes[shape.config.id]);
    if (shapesToAdd.length > 0) {
      ornate.current.addShape(shapesToAdd);
    }

    // Remove old shapes
    const shapesToRemove = Object.keys(prevAddedShapes).filter((shapeId) =>
      shapes.every((s) => s.config.id !== shapeId)
    );
    shapesToRemove.forEach((shapeId) => {
      prevAddedShapes[shapeId].shape.destroy();
    });

    if (shapesToRemove.length > 0 && ornate.current) {
      const removed = new Set(shapesToRemove);
      const selected = ornate.current.transformer.nodes();
      const stillValid = selected.filter((n) => !removed.has(n.id()));
      if (stillValid.length !== selected.length) {
        ornate.current.transformer.setSelectedNodes(stillValid as Node<OrnateShapeConfig>[]);
      }
    }

    // Update ref with new shapes
    addedShapesRef.current = shapes.reduce<Record<string, Shape<OrnateShapeConfig>>>(
      (acc, shape) => {
        acc[shape.config.id] = shape;
        return acc;
      },
      {}
    );

    // Call onShapesReady only once
    if (!shapesReadyCalledRef.current && shapes.length > 0) {
      shapesReadyCalledRef.current = true;
      if (onShapesReadyRef.current && ornate.current) {
        onShapesReadyRef.current(ornate.current);
      }
    }
  }, [shapes, isReady]);

  useEffect(() => {
    if (ornate.current && activeTool) {
      ornate.current.setActiveTool(activeTool);
    }
  }, [activeTool]);

  useEffect(() => {
    ornate.current?.setReadOnly(readOnly);
  }, [readOnly]);

  const providerValue = useMemo(
    () => ({
      // Expose instance as soon as Konva is mounted; shapes are often added via addShape(), not the shapes prop.
      ornateInstance: isReady ? (ornate.current ?? null) : null,
    }),
    [isReady]
  );

  return (
    <OrnateContext.Provider value={providerValue}>
      <div
        style={{
          width: "100%",
          height: "100%",
          position: "relative",
          overflow: "hidden",
        }}
      >
        {isReady && ornate.current && (
          <ContextMenu instance={ornate.current} {...contextMenuProps} />
        )}
        <div id={id} style={{ width: "100%", height: "100%" }} />
        {children}
      </div>
    </OrnateContext.Provider>
  );
};
