import { selectedShapesAtom } from "@/ornate/state";
import type Konva from "konva";
import intersectionWith from "lodash/intersectionWith";
import uniq from "lodash/uniq";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { useRecoilState } from "recoil";

import { createLogger } from "@/utils/logger";

import type { CogniteOrnate } from "../../../ornate";
import { isOrnateSelectionDebugEnabled } from "../../../selection-debug";
import type { OrnateShapeType } from "../../../shapes";
import { useCanvasRedraw } from "../../use-canvas-redraw";

import { CONTEXT_MENU_DEFAULT_HEIGHT, contextMenuPosition } from "./context-menu-position";
import type { ControlProps } from "./controls";
import { DocumentControl } from "./controls";
import { ContextMenuDivider, ContextMenuWrapper } from "./elements";

const log = createLogger("OrnateContextMenu");

export type OrnateContextMenuProps = {
  instance?: CogniteOrnate;
  /** When false, the selection toolbar is not rendered (e.g. actions moved into a popup card). */
  visible?: boolean;
  additionalControls?: (
    shapeTypes: OrnateShapeType[],
    nodes: Konva.Node[]
  ) => React.FC<ControlProps>[];
};

type Tag = "DOCUMENT";

const typeToTags: Record<OrnateShapeType, Tag[]> = {
  CIRCLE: [],
  RECT: [],
  LINE: [],
  GROUP: [],
  TEXT: [],
  FILE_URL: ["DOCUMENT"],
  IMAGE: [],
};

const tagToComponent: Record<Tag, React.FC<ControlProps>> = {
  DOCUMENT: DocumentControl,
};

export const ContextMenu: React.FC<OrnateContextMenuProps> = ({
  instance,
  visible = true,
  additionalControls,
}) => {
  const [selectedNodes, setSelectedNodes] = useRecoilState(selectedShapesAtom);
  const [isMoving, setIsMoving] = useState(false);
  const [xy, setXY] = useState([0, 0]);
  const [menuHeight, setMenuHeight] = useState(CONTEXT_MENU_DEFAULT_HEIGHT);
  const menuRef = useRef<HTMLDivElement>(null);

  const updatePosition = useCallback(() => {
    if (!instance) return;
    // eslint-disable-next-line no-underscore-dangle
    const box = instance.transformer._getNodeRect();
    const { x, y } = contextMenuPosition(
      { x: box.x, y: box.y, width: box.width ?? 0, height: box.height ?? 0 },
      menuHeightRef.current
    );

    setXY((prev) => (prev[0] === x && prev[1] === y ? prev : [x, y]));
  }, [instance]);
  const menuHeightRef = useRef(menuHeight);
  menuHeightRef.current = menuHeight;

  // Re-place once the real height is known, so the menu never overlaps the selection.
  useLayoutEffect(() => {
    const h = menuRef.current?.offsetHeight;
    if (h && h !== menuHeight) {
      setMenuHeight(h);
      menuHeightRef.current = h;
      updatePosition();
    }
  });

  const onNodeUpdate = useCallback(() => {
    if (!instance) return;
    const nodes = instance.transformer.nodes();
    if (isOrnateSelectionDebugEnabled()) {
      log.debug(
        "[ContextMenu] nodes-update transformer.nodes():",
        nodes.map((n) => n.id())
      );
    }
    setSelectedNodes(nodes);
    setIsMoving(false);
    updatePosition();
  }, [instance, setSelectedNodes, updatePosition]);

  const onDragStart = useCallback(() => {
    setIsMoving(true);
  }, []);

  const onDragEnd = useCallback(() => {
    updatePosition();
    setIsMoving(false);
  }, [updatePosition]);

  useEffect(() => {
    if (!instance) return () => null;

    instance.transformer.on("nodes-update", onNodeUpdate);
    instance.transformer.on("dragstart transformstart", onDragStart);
    instance.transformer.on("dragend transformend", onDragEnd);

    return () => {
      instance.transformer.off("nodes-update", onNodeUpdate);
      instance.transformer.off("dragstart transformstart", onDragStart);
      instance.transformer.off("dragend transformend", onDragEnd);
    };
  }, [instance, onDragEnd, onDragStart, onNodeUpdate]);

  useCanvasRedraw(instance, updatePosition);

  const shapeTypes = useMemo(() => {
    return uniq(
      (selectedNodes || [])
        .flatMap((node) => {
          if (node.attrs.type === "GROUP") {
            const childrenTags = (node as Konva.Group).children?.map(
              (n) => n.attrs.type as OrnateShapeType
            );
            return childrenTags;
          }
          return [node.attrs.type as OrnateShapeType];
        })
        .filter(Boolean) as OrnateShapeType[]
    );
  }, [selectedNodes]);

  const relevantTags = useMemo(() => {
    const tags = intersectionWith(...shapeTypes.map((type) => typeToTags[type]));
    return tags;
  }, [shapeTypes]);

  if (!visible || !selectedNodes || selectedNodes.length === 0 || isMoving) {
    return null;
  }

  const renderActions = () => {
    return relevantTags.map((tag) => {
      if (!instance) return null;

      const ActionComponent = tagToComponent[tag];
      if (!ActionComponent) return <div>{tag}</div>;

      return <ActionComponent key={tag} nodes={selectedNodes} instance={instance} />;
    });
  };

  const renderAdditionalActions = () => {
    if (!additionalControls) return [];
    const actions = additionalControls(shapeTypes, selectedNodes);
    return actions.map((ActionComponent, i) => {
      if (!instance) return null;

      const pathId = actions
        .slice(0, i + 1)
        .map((C) => C.displayName ?? C.name ?? "OrnateAdditionalControl")
        .join("|");
      return <ActionComponent key={pathId} nodes={selectedNodes} instance={instance} />;
    });
  };

  return (
    <ContextMenuWrapper
      ref={menuRef}
      className="ornate-context-menu"
      style={{
        transform: `translate(${xy[0]}px, ${xy[1]}px)`,
      }}
    >
      {/* The fixed icon slots first, so they sit in the same place for every selection; the
          type-specific controls (a sheet's page indicator and Split) follow past a divider. */}
      {renderAdditionalActions()}
      {additionalControls && relevantTags.length > 0 ? <ContextMenuDivider aria-hidden /> : null}
      {renderActions()}
    </ContextMenuWrapper>
  );
};
