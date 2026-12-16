import Konva from "konva";
import type { KonvaEventObject } from "konva/lib/Node";
import { vi } from "vitest";

import type { CogniteOrnate } from "@/ornate";
import { OrnateTransformer } from "@/ornate/ornate-transformer";

/** Minimal stage + host for Konva tool / ornate tests in happy-dom. */
export function createKonvaStage(size = { width: 800, height: 600 }) {
  const host = document.createElement("div");
  Object.defineProperty(host, "clientWidth", { value: size.width, configurable: true });
  Object.defineProperty(host, "clientHeight", { value: size.height, configurable: true });
  Object.defineProperty(host, "offsetWidth", { value: size.width, configurable: true });
  Object.defineProperty(host, "offsetHeight", { value: size.height, configurable: true });

  const parent = document.createElement("div");
  Object.defineProperty(parent, "offsetWidth", { value: size.width, configurable: true });
  Object.defineProperty(parent, "offsetHeight", { value: size.height, configurable: true });
  parent.appendChild(host);

  const stage = new Konva.Stage({ container: host, width: size.width, height: size.height });
  return { stage, host, parent };
}

/** CogniteOrnate-shaped stub with a live Konva stage (for tool / interaction tests). */
export function createMockOrnateViewer(overrides: Partial<CogniteOrnate> = {}) {
  const { stage, host } = createKonvaStage();
  const mainLayer = new Konva.Layer({ name: "mainLayer" });
  const topLayer = new Konva.Layer({ name: "topLayer" });
  stage.add(mainLayer);
  stage.add(topLayer);

  const setCursor = vi.fn();
  const emitSaveEvent = vi.fn();
  const addShape = vi.fn();

  const ornate = {
    stage,
    host,
    layers: { main: mainLayer, top: topLayer, background: new Konva.Layer() },
    interactionHandler: { setCursor },
    emitSaveEvent,
    addShape,
    groups: {} as Record<string, Konva.Group>,
    style: { fill: "#111111", stroke: "#000000", strokeWidth: 2, fontSize: "18" },
    ...overrides,
  } as unknown as CogniteOrnate;

  const transformer = new OrnateTransformer(ornate);
  topLayer.add(transformer);
  (ornate as CogniteOrnate).transformer = transformer;

  return {
    ornate,
    stage,
    host,
    mainLayer,
    topLayer,
    setCursor,
    emitSaveEvent,
    addShape,
    transformer,
  };
}

/** Build a Konva mouse event with optional target attrs. */
export function konvaMouseEvent(
  target: {
    attrs?: Record<string, unknown>;
    nodeId?: string;
    parent?: unknown;
    eventListeners?: Record<string, unknown>;
    getClassName?: () => string;
  } = {},
  button = 0
): KonvaEventObject<MouseEvent> {
  const node = {
    id: () => target.nodeId ?? "shape-1",
    attrs: { type: "RECT", ...(target.attrs ?? {}) },
    parent: target.parent ?? { attrs: {} },
    eventListeners: target.eventListeners ?? {},
    getClassName: () => target.getClassName?.() ?? "Rect",
    getParent: () => target.parent ?? null,
    visible: () => true,
    x: () => 0,
    y: () => 0,
    width: () => 100,
    height: () => 100,
  };
  return {
    target: node,
    evt: { button, preventDefault: vi.fn(), clientX: 100, clientY: 100 } as unknown as MouseEvent,
  } as KonvaEventObject<MouseEvent>;
}

/** Attach an ornate host element for CogniteOrnate constructor tests. */
export function mountOrnateContainer(id = "ornate-test-host"): HTMLDivElement {
  const wrapper = document.createElement("div");
  wrapper.id = id;
  Object.defineProperty(wrapper, "clientWidth", { value: 1024, configurable: true });
  Object.defineProperty(wrapper, "clientHeight", { value: 768, configurable: true });
  Object.defineProperty(wrapper, "offsetWidth", { value: 1024, configurable: true });
  Object.defineProperty(wrapper, "offsetHeight", { value: 768, configurable: true });
  document.body.appendChild(wrapper);
  return wrapper;
}
