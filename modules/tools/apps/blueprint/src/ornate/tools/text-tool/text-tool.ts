import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import sanitizeHtml from "sanitize-html";
import { v4 as uuid } from "uuid";

import { LAYERS } from "@/utils/layers";

import type { Tool, ToolNodeStyle, ToolType } from "..";
import { onViewportChange } from "../../canvas-motion";
import { HISTORY_LABELS } from "../../history/labels";
import type { CogniteOrnate } from "../../ornate";
import { Text } from "../../shapes";
import { savedFrameValue } from "../../shapes/text/text-frame";
import { insertStyles } from "../../utils";
import { resolveTextFillColor } from "../../utils/colors";
import { textSizeForZoom } from "../../utils/text-resize";
import { selectDrawnNode } from "../draw-utils";
import { TEXT_EDIT_BORDER_NAME } from "./text-edit-border";
import { captureTextEditSelection, clearTextEditSelection } from "./textEditSelection";
import {
  TEXT_RICH_HTML_ATTR,
  plainTextFromRichHtmlFragment,
  sanitizeTextRichHtml,
} from "./textRichHtml";

const safeHtmlPattern = /<(?:.|\n)*?>/gm;

const safeStrToHtml = (str = ""): string => {
  return sanitizeHtml(str).replace(safeHtmlPattern, "").replace(/\n/gi, "<br>");
};

const TEXT_EDIT_BORDER = TEXT_EDIT_BORDER_NAME;

function stagePointFromEvent(stage: Konva.Stage, nativeEvt: MouseEvent) {
  const c = stage.container();
  const rect = c.getBoundingClientRect();
  const scaleX = stage.scaleX() || 1;
  const scaleY = stage.scaleY() || 1;
  const pos = stage.position();
  return {
    x: (nativeEvt.clientX - rect.left - pos.x) / scaleX,
    y: (nativeEvt.clientY - rect.top - pos.y) / scaleY,
  };
}

function placeCaretAtEnd(el: HTMLElement) {
  const selection = window.getSelection();
  if (!selection || typeof document.createRange !== "function") return;
  const range = document.createRange();
  range.selectNodeContents(el);
  range.collapse(false);
  selection.removeAllRanges();
  selection.addRange(range);
}

function createRafScheduler(run: () => void): {
  schedule: () => void;
  cancel: () => void;
} {
  let id = 0;
  return {
    schedule: () => {
      if (id) return;
      id = requestAnimationFrame(() => {
        id = 0;
        run();
      });
    },
    cancel: () => {
      if (id) {
        cancelAnimationFrame(id);
        id = 0;
      }
    },
  };
}

export class TextTool implements Tool {
  ornate: CogniteOrnate;
  name: ToolType = "TEXT";
  cursor = "text";
  newText: Text | null = null;
  isToolUsingShapeSettings = true;
  group: Konva.Group | null = null;
  isEditing = false;
  /** Set by onMouseDown so the next edit session is recorded as "Add text" rather than "Edit text". */
  private pendingNewText = false;
  style?: ToolNodeStyle | undefined;

  constructor(ornateInstance: CogniteOrnate) {
    this.ornate = ornateInstance;
    insertStyles(
      `
        .div-textbox-placeholder {
          display: none;
        }
        .div-textbox, .div-textbox * {
          -webkit-text-fill-color: transparent;
        }
        .div-textbox:empty + .div-textbox-placeholder {
          display: block;
        }
      `,
      { id: "div-textbox-style" }
    );
  }

  onTextEdit = (textNode: Konva.Text) => {
    if (this.isEditing) {
      return;
    }
    this.isEditing = true;
    const historyLabel = this.pendingNewText ? HISTORY_LABELS.addText : HISTORY_LABELS.editText;
    this.pendingNewText = false;

    const stage = this.ornate.stage;
    const stageContainer = stage.container();

    // The canvas keeps drawing the text while it is edited (the editor only supplies the caret and
    // selection), so ending the edit cannot move it.
    const prevOpacity = textNode.opacity();
    textNode.listening(false);

    const nodeTextValue = textNode.text();
    const prevRichHtml = textNode.getAttr(TEXT_RICH_HTML_ATTR) as string | undefined;

    const borderRect = new Konva.Rect({
      stroke: "rgba(74, 103, 251, 0.9)",
      strokeWidth: 1,
      fill: "rgba(0,0,0,0)",
      dash: [4, 4],
      name: TEXT_EDIT_BORDER,
      listening: false,
      preventSerialize: true,
    });
    this.ornate.layers.top.add(borderRect);

    const textarea = document.createElement("div");
    textarea.contentEditable = "true";
    document.body.appendChild(textarea);
    textarea.innerHTML =
      typeof prevRichHtml === "string" && prevRichHtml.length > 0
        ? sanitizeTextRichHtml(prevRichHtml)
        : safeStrToHtml(nodeTextValue);
    textarea.className = "div-textbox";
    textarea.style.position = "fixed";
    textarea.style.border = "none";
    textarea.style.zIndex = String(LAYERS.canvasTextEditor);
    textarea.style.padding = "0px";
    textarea.style.margin = "0px";
    textarea.style.overflow = "hidden";
    textarea.style.background = "none";
    textarea.style.outline = "none";
    textarea.style.resize = "none";
    textarea.style.transformOrigin = "left top";
    const fill = textNode.fill();
    textarea.style.color =
      typeof fill === "string" ? resolveTextFillColor(fill) : resolveTextFillColor();
    textarea.style.caretColor = textarea.style.color;

    const placeholder = document.createElement("div");
    placeholder.style.color = "#bfbfbf";
    placeholder.style.position = "fixed";
    placeholder.style.padding = "0px";
    placeholder.style.margin = "0px";
    placeholder.style.border = "none";
    placeholder.style.zIndex = String(LAYERS.canvasTextEditor + 1);
    placeholder.innerText = "Type something";
    placeholder.className = "div-textbox-placeholder";
    document.body.appendChild(placeholder);

    const commitCurrentHtmlToTextNode = () => {
      const sanitized = sanitizeTextRichHtml(textarea.innerHTML);
      const plain = plainTextFromRichHtmlFragment(sanitized);
      if (!plain.trim()) {
        textNode.setAttr(TEXT_RICH_HTML_ATTR, undefined);
      } else {
        textNode.setAttr(TEXT_RICH_HTML_ATTR, sanitized);
      }
      textNode.text(plain);
    };

    const syncTextNodeFromEditor = () => {
      const plain = plainTextFromRichHtmlFragment(sanitizeTextRichHtml(textarea.innerHTML));
      textNode.text(plain);
      textNode.getLayer()?.batchDraw();
      schedulePosition();
    };

    const updatePosition = () => {
      if (!textarea.isConnected) {
        return;
      }
      const textBox = textNode.getClientRect({ relativeTo: stage });
      const glyphOrigin = textNode.getAbsoluteTransform(stage).point({ x: 0, y: 0 });
      const sp = stage.position();
      const scaleX = stage.scaleX() || 1;
      const scaleY = stage.scaleY() || 1;
      const c = stageContainer.getBoundingClientRect();
      const lineHeightMult = Math.max(1, Number(textNode.lineHeight()) || 1.2);
      const minW = 4;
      const minH = Math.max(4, lineHeightMult * textNode.fontSize());
      const boxW = Math.max(textBox.width, minW);
      const boxH = Math.max(textBox.height, minH);

      borderRect.setAttrs({
        x: textBox.x,
        y: textBox.y,
        width: boxW,
        height: boxH,
      });
      borderRect.getLayer()?.batchDraw();

      // Stage-local rect → screen pixels: container offset + pan + scaled content
      // (matches getRelativePointerPosition / stagePointFromEvent inverse)
      const left = c.left + sp.x + glyphOrigin.x * scaleX;
      const top = c.top + sp.y + glyphOrigin.y * scaleY;
      textarea.style.top = `${top}px`;
      textarea.style.left = `${left}px`;
      const minWpx = Math.max(textNode.width(), minW) * scaleX;
      const minHpx = Math.max(textNode.height(), minH) * scaleY;
      textarea.style.minWidth = `${minWpx}px`;
      textarea.style.minHeight = `${minHpx}px`;
      textarea.style.fontSize = `${textNode.fontSize() * scaleX}px`;
      textarea.style.lineHeight = String(textNode.lineHeight());
      textarea.style.fontFamily = textNode.fontFamily();
      const fontStyleParts = textNode.fontStyle().split(/\s+/);
      textarea.style.fontStyle = fontStyleParts.includes("italic") ? "italic" : "normal";
      textarea.style.fontWeight = fontStyleParts.includes("bold") ? "bold" : "normal";
      textarea.style.textAlign = textNode.align();
      const rot = textNode.rotation();
      textarea.style.transform = rot ? `rotateZ(${rot}deg)` : "";

      placeholder.style.top = `${top}px`;
      placeholder.style.left = `${left}px`;
      placeholder.style.fontSize = `${textNode.fontSize() * scaleX}px`;
      placeholder.style.lineHeight = String(textNode.lineHeight());
      placeholder.style.fontFamily = textNode.fontFamily();
      placeholder.style.fontStyle = textarea.style.fontStyle;
      placeholder.style.fontWeight = textarea.style.fontWeight;
      placeholder.style.textAlign = textNode.align();
      placeholder.style.minWidth = `${minWpx}px`;
      placeholder.style.minHeight = `${minHpx}px`;
      placeholder.style.transform = rot ? `rotateZ(${rot}deg)` : "";
    };

    const { schedule: schedulePosition, cancel: cancelRaf } = createRafScheduler(() => {
      updatePosition();
    });

    textarea.addEventListener("input", syncTextNodeFromEditor);

    const onStageTransform = () => {
      schedulePosition();
    };

    const onWindowWheel = () => {
      schedulePosition();
    };

    const onDocumentSelectionChange = () => {
      captureTextEditSelection();
    };
    const onTextareaInputSel = () => {
      captureTextEditSelection();
    };

    try {
      updatePosition();
    } catch {
      /* best-effort overlay */
    }

    setTimeout(() => {
      textarea.focus();
      placeCaretAtEnd(textarea);
    });

    const tearDownPositionListeners = () => {
      document.removeEventListener("selectionchange", onDocumentSelectionChange);
      textarea.removeEventListener("keyup", onTextareaInputSel);
      textarea.removeEventListener("mouseup", onTextareaInputSel);
      clearTextEditSelection();
      cancelRaf();
      offViewportChange();
      window.removeEventListener("wheel", onWindowWheel, true);
      window.removeEventListener("scroll", onWindowWheel, true);
      window.removeEventListener("resize", onWindowWheel);
    };

    const offViewportChange = onViewportChange(stage, onStageTransform);
    window.addEventListener("wheel", onWindowWheel, {
      capture: true,
      passive: true,
    });
    window.addEventListener("scroll", onWindowWheel, {
      capture: true,
      passive: true,
    });
    window.addEventListener("resize", onWindowWheel, { passive: true });
    document.addEventListener("selectionchange", onDocumentSelectionChange);
    textarea.addEventListener("keyup", onTextareaInputSel);
    textarea.addEventListener("mouseup", onTextareaInputSel);

    const isOutsideTextUi = (target: EventTarget | null) => {
      if (target === textarea) return false;
      if (target === placeholder) return false;
      if (target instanceof Node) {
        if (textarea.contains(target) || placeholder.contains(target)) {
          return false;
        }
      }
      return true;
    };

    const handleOutsideClick = (e: MouseEvent) => {
      e.cancelBubble = true;
      if (isOutsideTextUi(e.target)) {
        commitCurrentHtmlToTextNode();
        removeTextarea();
      }
    };

    const removeTextarea = () => {
      if (!this.isEditing) {
        return;
      }
      this.isEditing = false;
      window.removeEventListener("mousedown", handleOutsideClick);
      tearDownPositionListeners();
      textarea.remove();
      borderRect.destroy();
      this.ornate.layers.top.draw();
      placeholder.remove();
      this.newText?.shape.off("ornate_text_destroy", removeTextarea);
      if (textNode.text()) {
        textNode.opacity(prevOpacity);
        textNode.listening(true);
      } else {
        // An emptied text goes away in the same undo step as the edit; it must not stay selected.
        const transformer = this.ornate.transformer;
        if (transformer?.nodes().includes(textNode)) transformer.setSelectedNodes([]);
        textNode.destroy();
      }
      this.ornate.emitSaveEvent({ history: historyLabel });
      // A finished text stays selected so it can be moved or restyled right away.
      if (textNode.text() && textNode.getStage()) selectDrawnNode(this.ornate, textNode);
    };

    this.newText?.shape.on("ornate_text_destroy", removeTextarea);

    textarea.addEventListener("keydown", (e: KeyboardEvent) => {
      e.cancelBubble = true;

      if (e.key === "Enter" && !e.shiftKey) {
        commitCurrentHtmlToTextNode();
        removeTextarea();
        return;
      }
      if (e.key === "Escape") {
        textNode.setAttr(TEXT_RICH_HTML_ATTR, prevRichHtml);
        textNode.text(nodeTextValue);
        textNode.getLayer()?.batchDraw();
        removeTextarea();
      }
    });
    // Defer past the current gesture so the opening mousedown/click is not
    // treated as an outside close. If edit ended first, skip (no listener leak).
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        if (!textarea.isConnected) {
          return;
        }
        window.addEventListener("mousedown", handleOutsideClick);
      });
    });
  };

  onMouseDown = (e: KonvaEventObject<MouseEvent>) => {
    if (e.target.parent?.attrs.boundBoxFunc) {
      return;
    }
    if (this.isEditing) {
      if (document.body.querySelector<HTMLElement>(".div-textbox")) {
        return;
      }
      this.isEditing = false;
    }
    const groupName = e.target.attrs?.attachedToGroup || e.target.attrs?.groupId;
    this.group = this.ornate.stage.findOne<Konva.Group>(`#${groupName}`) || null;
    const rel = this.ornate.stage.getRelativePointerPosition();
    const translatedMousePosition = rel ?? stagePointFromEvent(this.ornate.stage, e.evt);

    // Readable where it's placed: the style size is what the text measures on screen.
    const fontSize = textSizeForZoom(
      Number(this.ornate.style?.fontSize) || 18,
      this.ornate.stage.scaleX()
    );

    this.newText = new Text({
      id: uuid(),
      text: "",
      x: translatedMousePosition.x,
      // The text cursor's hotspot is mid-height, so center the first line on the click.
      y: translatedMousePosition.y - fontSize / 2,
      userGenerated: true,
      type: "TEXT",
      name: "drawing",
      groupId: groupName,
      fill: resolveTextFillColor(this.ornate.style?.fill),
      textBackground: savedFrameValue("textBackground", this.ornate.style?.textBackground),
      textBorder: savedFrameValue("textBorder", this.ornate.style?.textBorder),
      textBorderWidth: savedFrameValue("textBorderWidth", this.ornate.style?.textBorderWidth),
      fontSize,
    });

    this.ornate.addShape([this.newText]);
    this.pendingNewText = true;
    this.onTextEdit(this.newText.shape);
  };

  onDestroy = () => {
    this.newText?.shape.fire("ornate_text_destroy");
  };
}
