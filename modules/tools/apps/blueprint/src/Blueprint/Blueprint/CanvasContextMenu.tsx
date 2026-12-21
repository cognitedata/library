import { Menu } from "@cognite/cogs.js";
import type Konva from "konva";
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { RefObject } from "react";

import type { CogniteOrnate } from "@/ornate";
import { getActionAvailability } from "@/ornate/actions/availability";
import { getPointerPositionOnCanvas } from "@/ornate/actions/clipboard";
import { executeCopy, executeCut, executePaste } from "@/ornate/actions/execute";
import { onViewportChange } from "@/ornate/canvas-motion";
import { CONTEXT_MENU_REQUEST_EVENT, type ContextMenuRequest } from "@/ornate/ornate-interactions";
import { ActionMenuItem } from "@/ornate/react/components/actions/action-ui";

import { useDismissOnEscape } from "@/utils/blocking-surfaces";
import { LAYER_CLASS } from "@/utils/layers";
import { cn } from "@/utils/ui";
import type { DeleteCanvasShapesOptions } from "../hooks/useDeleteCanvasShapes";
import { useSheetUpdateCheck } from "../updates/sheet-update-check";
import { selectableFor, selectableUnderPointer } from "./context-menu-target";
import { LockMenuItem, SelectionActionRows, hasSelectionActionRows } from "./shape-actions";

type OpenMenu = {
  x: number;
  y: number;
  nodes: Konva.Node[];
  /** Where Paste lands (layer space); fixed when the menu opened. */
  pasteAt?: { x: number; y: number };
};

/**
 * What a right click is aimed at, mirroring how a left click selects: a node with a type, an inner
 * node that forces its group, or a node pointing at a group. Anything else is empty canvas.
 */
function resolveSelectableTarget(ornate: CogniteOrnate, target: Konva.Node | null) {
  if (!target) return undefined;
  // The selection frame covers whatever is under it: look through it to the item that was clicked
  // (a shape on a selected sheet must not turn into the sheet), else it is the selection.
  for (let p: Konva.Node | null = target; p; p = p.getParent()) {
    if (p === ornate.transformer) {
      const selected = ornate.transformer.nodes();
      const under = selectableUnderPointer(ornate);
      // A multi-selection stays whole unless the click is on one of its own items; a single
      // selected sheet gives way to the shape that was clicked on it.
      if (under && (selected.length <= 1 || selected.some((n) => n.id() === under.id()))) {
        return under;
      }
      return selected[0];
    }
  }
  return selectableFor(ornate, target);
}

type CanvasContextMenuProps = {
  ornateViewerRef: RefObject<CogniteOrnate | undefined>;
  isReady: boolean;
  canDelete: boolean;
  deleteShapes: (nodes: Konva.Node[], options?: DeleteCanvasShapesOptions) => void;
};

/**
 * Right-click menu. Right mouse also pans, so the stage only requests the menu for a click that
 * did not move (see `OrnateInteractions`). Same actions, names, icons, shortcuts and disabled
 * reasons as the selection toolbar and the shortcuts.
 */
export function CanvasContextMenu({
  ornateViewerRef,
  isReady,
  canDelete,
  deleteShapes,
}: CanvasContextMenuProps) {
  const [menu, setMenu] = useState<OpenMenu | null>(null);
  const [placement, setPlacement] = useState<{ left: number; top: number } | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);
  const checkSheet = useSheetUpdateCheck(ornateViewerRef.current ?? undefined);

  const close = useCallback(() => {
    setMenu(null);
    setPlacement(null);
  }, []);

  // Open on the stage's request.
  useEffect(() => {
    const ornate = ornateViewerRef.current;
    if (!ornate || !isReady) return;
    const stage = ornate.stage;

    const onRequest = (e: unknown) => {
      const { clientX, clientY, target } = e as ContextMenuRequest;
      if (ornate.activeTool?.name !== "SELECT") return;

      const resolved = resolveSelectableTarget(ornate, target);
      if (resolved) {
        const selectedIds = new Set(ornate.transformer.nodes().map((n) => n.id()));
        if (!selectedIds.has(resolved.id()))
          ornate.transformer.setSelectedNodes([resolved] as never);
      }
      const nodes = resolved ? [...ornate.transformer.nodes()] : [];
      // A viewer has nothing to paste into and nothing to act on: skip an empty menu.
      if (nodes.length === 0 && ornate.readOnly) return;

      setPlacement(null);
      setMenu({
        x: clientX,
        y: clientY,
        nodes,
        pasteAt: getPointerPositionOnCanvas(ornate),
      });
    };

    stage.on(CONTEXT_MENU_REQUEST_EVENT, onRequest);
    // Moving or zooming the canvas leaves the menu pointing at nothing.
    const offViewportChange = onViewportChange(stage, close);
    return () => {
      stage.off(CONTEXT_MENU_REQUEST_EVENT, onRequest);
      offViewportChange();
    };
  }, [ornateViewerRef, isReady, close]);

  // Esc (through the dismiss stack, before the canvas shortcuts see it) and outside clicks close it.
  useDismissOnEscape(close, menu != null);
  useEffect(() => {
    if (!menu) return;
    const onPointerDown = (e: MouseEvent) => {
      const target = e.target as Element;
      if (containerRef.current?.contains(target)) return;
      // Submenus (Arrange, Attach to sheet) render in a popper outside this container.
      if (target.closest?.("[data-tippy-root]")) return;
      close();
    };
    window.addEventListener("mousedown", onPointerDown, true);
    window.addEventListener("blur", close);
    window.addEventListener("resize", close);
    return () => {
      window.removeEventListener("mousedown", onPointerDown, true);
      window.removeEventListener("blur", close);
      window.removeEventListener("resize", close);
    };
  }, [menu, close]);

  // Keep the menu on screen.
  useLayoutEffect(() => {
    if (!menu || !containerRef.current) return;
    const rect = containerRef.current.getBoundingClientRect();
    const margin = 8;
    const left = Math.max(margin, Math.min(menu.x, window.innerWidth - rect.width - margin));
    const top = Math.max(margin, Math.min(menu.y, window.innerHeight - rect.height - margin));
    setPlacement((prev) => (prev && prev.left === left && prev.top === top ? prev : { left, top }));
  }, [menu]);

  const ornate = ornateViewerRef.current;
  if (!menu || !ornate) return null;

  const { nodes } = menu;
  const ctx = { canDelete };
  const has = nodes.length > 0;
  const rowProps = {
    nodes,
    instance: ornate,
    canEdit: !ornate.readOnly,
    showEditActions: !ornate.readOnly,
    canDelete,
    onDelete: (target: Konva.Node[]) => deleteShapes(target),
    onDone: close,
  };
  const hasRows = hasSelectionActionRows(rowProps, checkSheet != null);
  // Lock / Unlock leads the selection rows (the toolbar and cards have it as an icon instead).
  const showLock = !ornate.readOnly;
  const av = (action: Parameters<typeof getActionAvailability>[2]) =>
    getActionAvailability(ornate, nodes, action, ctx);
  const run = (fn: () => void) => () => {
    close();
    fn();
  };

  return (
    <div
      ref={containerRef}
      role="presentation"
      className={cn("fixed rounded-md shadow-lg", LAYER_CLASS.popup)}
      style={{
        left: placement?.left ?? menu.x,
        top: placement?.top ?? menu.y,
        visibility: placement ? "visible" : "hidden",
      }}
      onContextMenu={(e) => e.preventDefault()}
      // Keep the canvas selection when the menu is clicked.
      onMouseDown={(e) => e.preventDefault()}
    >
      <Menu>
        {has ? (
          <>
            <ActionMenuItem
              action="cut"
              availability={av("cut")}
              onClick={run(() => executeCut(ornate, nodes, deleteShapes))}
            />
            <ActionMenuItem
              action="copy"
              availability={av("copy")}
              onClick={run(() => executeCopy(ornate, nodes))}
            />
          </>
        ) : null}
        <ActionMenuItem
          action="paste"
          availability={getActionAvailability(ornate, nodes, "paste", ctx)}
          onClick={run(() => executePaste(ornate, menu.pasteAt))}
        />
        {has && (showLock || hasRows) ? (
          <>
            <Menu.Divider />
            {showLock ? <LockMenuItem nodes={nodes} instance={ornate} onDone={close} /> : null}
            <SelectionActionRows {...rowProps} />
          </>
        ) : null}
      </Menu>
    </div>
  );
}
