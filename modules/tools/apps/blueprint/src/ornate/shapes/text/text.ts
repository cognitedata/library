import Konva from "konva";
import type { TextConfig } from "konva/lib/shapes/Text";
import { v4 as uuid } from "uuid";

import {
  ANNOTATION_DEFAULT_CORNER_RADIUS,
  ANNOTATION_DEFAULT_STROKE,
  ANNOTATION_DEFAULT_STROKE_WIDTH,
  linkedDrawingKind,
} from "@/Blueprint/utils/annotation-targets";
import { Shape } from "../shape";
import type { OrnateShapeConfig } from "../types";
import {
  DEFAULT_TEXT_FRAME,
  type FramePaint,
  setTextFramePaint,
  textFramePaint,
  textSelectionWash,
} from "./text-frame";

export type OrnateTextConfig = OrnateShapeConfig & TextConfig;

const PADDING_EM = 0.2;

function drawFrame(
  ctx: Konva.Context,
  node: Konva.Text,
  padding: number,
  style: FramePaint,
  radius = 0,
  screenStroke = false
) {
  const c = ctx._context;
  const w = node.width() + 2 * padding;
  const h = node.height() + 2 * padding;
  c.save();
  c.globalAlpha *= style.opacity ?? 1;
  c.beginPath();
  if (radius && c.roundRect) c.roundRect(-padding, -padding, w, h, radius);
  else c.rect(-padding, -padding, w, h);
  if (style.fill && style.fill !== "transparent") {
    c.fillStyle = style.fill;
    c.fill();
  }
  if (style.stroke && style.stroke !== "transparent" && style.strokeWidth) {
    if (screenStroke) {
      const ratio = ctx.getCanvas().getPixelRatio();
      c.setTransform(ratio, 0, 0, ratio, 0, 0);
    }
    c.strokeStyle = style.stroke;
    c.lineWidth = style.strokeWidth;
    c.stroke();
  }
  c.restore();
}

class FramedText extends Konva.Text {
  private framePadding() {
    return this.fontSize() * PADDING_EM;
  }

  private hasFrame() {
    return (
      (this.attrs.textBackground && this.attrs.textBackground !== "transparent") ||
      this.borderWidth() > 0
    );
  }

  private ownOuterPadding() {
    return this.hasFrame() ? this.framePadding() + this.borderWidth() : 0;
  }

  private borderWidth() {
    return this.attrs.textBorder && this.attrs.textBorder !== "transparent"
      ? Number(this.attrs.textBorderWidth ?? DEFAULT_TEXT_FRAME.textBorderWidth)
      : 0;
  }

  override getSelfRect() {
    const kind = linkedDrawingKind(this.attrs);
    const pad = this.ownOuterPadding() + (kind === "asset" ? this.framePadding() : 0);
    const halfStroke =
      kind === "asset"
        ? (textFramePaint(this)?.strokeWidth ?? ANNOTATION_DEFAULT_STROKE_WIDTH) / 2
        : 0;
    const scale = this.getAbsoluteScale();
    const px = pad + halfStroke / (Math.abs(scale.x) || 1);
    const py = pad + halfStroke / (Math.abs(scale.y) || 1);
    return {
      x: -px,
      y: -py,
      width: this.width() + px * 2,
      height: this.height() + py * 2,
    };
  }

  override _hitFunc(ctx: Konva.Context) {
    const r = this.getSelfRect();
    ctx.beginPath();
    ctx.rect(r.x, r.y, r.width, r.height);
    ctx.closePath();
    ctx.fillStrokeShape(this);
  }

  /** The annotation box of asset-linked text: one rect for its wash, rule paint and outline. */
  private drawAssetBox(ctx: Konva.Context, style: FramePaint, screenStroke: boolean) {
    drawFrame(
      ctx,
      this,
      this.ownOuterPadding() + this.framePadding(),
      style,
      ANNOTATION_DEFAULT_CORNER_RADIUS,
      screenStroke
    );
  }

  override _sceneFunc(ctx: Konva.Context) {
    const kind = linkedDrawingKind(this.attrs);
    const paint = textFramePaint(this);
    if (this.hasFrame()) {
      drawFrame(ctx, this, this.framePadding() + this.borderWidth() / 2, {
        fill: this.attrs.textBackground,
        stroke: this.attrs.textBorder,
        strokeWidth: this.borderWidth(),
        ...(kind === "timeseries" ? paint : {}),
      });
    }
    const wash = kind === "asset" ? textSelectionWash(this) : undefined;
    // The wash fills the annotation box, over the text's own background and under the glyphs.
    if (wash) this.drawAssetBox(ctx, { fill: wash }, false);
    super._sceneFunc(ctx);
    if (kind === "asset") {
      this.drawAssetBox(
        ctx,
        {
          stroke: ANNOTATION_DEFAULT_STROKE,
          strokeWidth: ANNOTATION_DEFAULT_STROKE_WIDTH,
          ...paint,
        },
        true
      );
    }
  }
}

export class Text extends Shape<OrnateTextConfig> {
  shape: Konva.Text;
  constructor(config: OrnateTextConfig) {
    super(config);
    this.shape = new FramedText({
      ...config,
      id: config.id || uuid(),
      type: "TEXT",
    });
    this.shape.on("coreAssetExternalIdChange coreTimeseriesExternalIdChange", () =>
      setTextFramePaint(this.shape)
    );
    this.init();
  }
}
