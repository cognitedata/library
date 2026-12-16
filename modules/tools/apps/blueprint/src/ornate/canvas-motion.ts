import type Konva from "konva";

const VIEWPORT_EVENTS = ["xChange", "yChange", "scaleXChange", "scaleYChange"];

let subscriptionCount = 0;

/**
 * Fires on any pan or zoom of the stage (right-drag, trackpad, wheel, pinch, zoom tweens) because
 * they all end up changing the stage's x/y/scale. Use it for things that should go away when the
 * viewport moves. Returns an unsubscribe function.
 */
export function onViewportChange(stage: Konva.Stage, callback: () => void): () => void {
  subscriptionCount += 1;
  const events = VIEWPORT_EVENTS.map((name) => `${name}.viewport${subscriptionCount}`).join(" ");
  stage.on(events, callback);
  return () => {
    stage.off(events);
  };
}

/**
 * Fires once after a burst of layer redraws (stage pan/zoom and shape moves both redraw) and when
 * the window resizes. Use it for things that should stay attached to a shape. Konva draws all
 * layers in one animation-frame callback, so a microtask runs after the last layer and before the
 * browser paints: the popup moves in the same frame as the canvas. A redraw is not proof that
 * anything moved, so callers must compare what they measured before updating state. Returns an
 * unsubscribe function.
 */
export function onCanvasRedraw(ornate: { stage: Konva.Stage }, callback: () => void): () => void {
  subscriptionCount += 1;
  const event = `draw.redraw${subscriptionCount}`;
  const layers = ornate.stage.getLayers();
  let pending = false;
  let active = true;

  const schedule = () => {
    if (pending) return;
    pending = true;
    queueMicrotask(() => {
      pending = false;
      if (active) callback();
    });
  };

  layers.forEach((layer) => layer.on(event, schedule));
  window.addEventListener("resize", schedule);

  return () => {
    active = false;
    layers.forEach((layer) => layer.off(event));
    window.removeEventListener("resize", schedule);
  };
}
