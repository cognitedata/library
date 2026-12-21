/**
 * The unit on a time series tag can be turned off per tag. The choice is the chip's saved
 * `hideUnit` attr (missing = unit shown), set from Customize's "Show unit" switch (the card's
 * Customize panel, or the floating toolbar's Customize for one or several tags), as one undo step,
 * and it survives save/reload and rule paint resets.
 */
import { applyRuleOutputToShape } from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import { CustomizeMenu } from "@/Blueprint/Blueprint/shape-actions";
import { setTagUnitVisibility, tagShowsUnit } from "@/Blueprint/utils/tag-unit";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithoutProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

describe("per-tag unit toggle", () => {
  let ornate: CogniteOrnate;

  const addChip = (id: string, attrs: Record<string, unknown> = {}) => {
    ornate.addShape([
      new Rect({
        id,
        type: "RECT",
        width: 60,
        height: 20,
        coreTimeseriesExternalId: `ts-${id}`,
        ...attrs,
      }),
    ]);
    return ornate.getNodeById(id, { silent: true }) as Konva.Node;
  };

  beforeEach(() => {
    mountOrnateContainer("tag-unit-host");
    ornate = new CogniteOrnate({ container: "#tag-unit-host" });
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("shows the unit by default and hides it with one named, undoable step", () => {
    const chip = addChip("c1");
    ornate.history.rebase();
    expect(tagShowsUnit(chip.attrs)).toBe(true);

    expect(setTagUnitVisibility(ornate, [chip], false)).toBe(true);
    expect(chip.attrs.hideUnit).toBe(true);
    expect(ornate.history.getState().undoLabel).toBe("Hide unit");

    ornate.history.undo();
    expect(chip.attrs).not.toHaveProperty("hideUnit");
    ornate.history.redo();
    expect(chip.attrs.hideUnit).toBe(true);
  });

  it("is saved with the shape and survives reload and a rule paint reset", () => {
    const chip = addChip("c1", { fill: "gray" });
    setTagUnitVisibility(ornate, [chip], false);

    const saved = structuredClone(ornate.export());
    ornate.load(saved as never, { fileUrl: ornate.getFileUrlExplodeMerge() });
    const reloaded = ornate.getNodeById("c1", { silent: true }) as Konva.Node;
    expect(reloaded.attrs.hideUnit).toBe(true);

    applyRuleOutputToShape(reloaded, "c1", [], {}, { forceClear: true });
    expect(reloaded.attrs.hideUnit).toBe(true);
  });

  it("Customize's switch changes every selected tag as one undo step", async () => {
    const a = addChip("a");
    const b = addChip("b", { hideUnit: true });
    const plain = addChip("plain", { coreTimeseriesExternalId: undefined });
    ornate.history.rebase();

    renderWithoutProviders(<CustomizeMenu nodes={[a, b, plain]} instance={ornate} />);
    // One tag still shows its unit, so the switch is on and turning it off hides it everywhere.
    const toggle = screen.getByLabelText("Show unit");
    expect(toggle).toBeChecked();
    await userEvent.click(toggle);

    expect(a.attrs.hideUnit).toBe(true);
    expect(b.attrs.hideUnit).toBe(true);
    expect(plain.attrs).not.toHaveProperty("hideUnit");
    expect(ornate.history.getState().undoDepth).toBe(1);
    ornate.history.undo();
    expect(a.attrs).not.toHaveProperty("hideUnit");
    expect(b.attrs.hideUnit).toBe(true);
  });
});
