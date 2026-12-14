import { createKonvaStage } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { onCanvasRedraw, onViewportChange } from "./canvas-motion";

describe("canvas-motion", () => {
  let stage: Konva.Stage;
  let main: Konva.Layer;
  let top: Konva.Layer;

  beforeEach(() => {
    vi.useFakeTimers();
    ({ stage } = createKonvaStage());
    main = new Konva.Layer();
    top = new Konva.Layer();
    stage.add(main);
    stage.add(top);
  });

  afterEach(() => {
    vi.useRealTimers();
    stage.destroy();
  });

  describe("onViewportChange", () => {
    it("fires for position and scale changes", () => {
      const cb = vi.fn();
      onViewportChange(stage, cb);

      stage.x(10);
      stage.y(20);
      stage.scaleX(2);
      stage.scaleY(2);

      expect(cb).toHaveBeenCalledTimes(4);
    });

    it("fires when the position is set in one call", () => {
      const cb = vi.fn();
      onViewportChange(stage, cb);
      stage.position({ x: 5, y: 5 });
      expect(cb).toHaveBeenCalled();
    });

    it("stops after unsubscribing without removing other subscribers", () => {
      const first = vi.fn();
      const second = vi.fn();
      const off = onViewportChange(stage, first);
      onViewportChange(stage, second);

      off();
      stage.x(10);

      expect(first).not.toHaveBeenCalled();
      expect(second).toHaveBeenCalledTimes(1);
    });
  });

  describe("onCanvasRedraw", () => {
    const flushMicrotasks = () => Promise.resolve();

    it("merges draws of several layers into one callback, before the next frame", async () => {
      const cb = vi.fn();
      onCanvasRedraw({ stage }, cb);

      main.draw();
      top.draw();
      main.draw();
      expect(cb).not.toHaveBeenCalled();

      await flushMicrotasks();
      expect(cb).toHaveBeenCalledTimes(1);

      main.draw();
      await flushMicrotasks();
      expect(cb).toHaveBeenCalledTimes(2);
    });

    it("fires once for a window resize", async () => {
      const cb = vi.fn();
      onCanvasRedraw({ stage }, cb);

      window.dispatchEvent(new Event("resize"));
      window.dispatchEvent(new Event("resize"));
      await flushMicrotasks();

      expect(cb).toHaveBeenCalledTimes(1);
    });

    it("stops after unsubscribing, including a callback already queued", async () => {
      const cb = vi.fn();
      const off = onCanvasRedraw({ stage }, cb);

      main.draw();
      off();
      await flushMicrotasks();
      main.draw();
      window.dispatchEvent(new Event("resize"));
      await flushMicrotasks();

      expect(cb).not.toHaveBeenCalled();
    });
  });
});
