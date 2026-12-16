import { VIEW_ONLY_REASON } from "@/ornate/actions/availability";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  nextTagUnitVisibility,
  selectionHasTag,
  setTagUnitVisibility,
  tagShowsUnit,
  tagUnitDisabledReason,
} from "./tag-unit";

describe("tag unit visibility", () => {
  let ornate: CogniteOrnate;

  const add = (id: string, attrs: Record<string, unknown> = {}) => {
    ornate.addShape([new Rect({ id, type: "RECT", width: 40, height: 20, ...attrs })]);
    return ornate.getNodeById(id, { silent: true }) as Konva.Node;
  };
  const chip = (id: string, attrs: Record<string, unknown> = {}) =>
    add(id, { coreTimeseriesExternalId: `ts-${id}`, ...attrs });

  beforeEach(() => {
    mountOrnateContainer("tag-unit-util");
    ornate = new CogniteOrnate({ container: "#tag-unit-util" });
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("a tag shows its unit unless hideUnit is true", () => {
    expect(tagShowsUnit(undefined)).toBe(true);
    expect(tagShowsUnit({})).toBe(true);
    expect(tagShowsUnit({ hideUnit: false })).toBe(true);
    expect(tagShowsUnit({ hideUnit: true })).toBe(false);
  });

  it("only time series chips count: linked drawings and other shapes do not", () => {
    expect(selectionHasTag([chip("c")])).toBe(true);
    expect(selectionHasTag([add("plain")])).toBe(false);
    expect(
      selectionHasTag([add("linked", { coreTimeseriesExternalId: "t", manualLink: "timeseries" })])
    ).toBe(false);
    expect(selectionHasTag([])).toBe(false);
  });

  it("hides the unit while any selected tag shows it, else shows it", () => {
    const shown = chip("a");
    const hidden = chip("b", { hideUnit: true });
    expect(nextTagUnitVisibility([shown, hidden])).toBe(false);
    expect(nextTagUnitVisibility([hidden])).toBe(true);
  });

  it("sets and clears the attr on chips only, recording one step each time", () => {
    const a = chip("a");
    const b = chip("b");
    const plain = add("plain");
    const linked = add("linked", { coreTimeseriesExternalId: "t", manualLink: "timeseries" });
    ornate.history.rebase();

    expect(setTagUnitVisibility(ornate, [a, b, plain, linked], false)).toBe(true);
    expect([a.attrs.hideUnit, b.attrs.hideUnit]).toEqual([true, true]);
    expect(plain.attrs).not.toHaveProperty("hideUnit");
    expect(linked.attrs).not.toHaveProperty("hideUnit");
    expect(ornate.history.getState()).toMatchObject({ undoDepth: 1, undoLabel: "Hide unit" });

    expect(setTagUnitVisibility(ornate, [a, b], true)).toBe(true);
    expect(a.attrs).not.toHaveProperty("hideUnit");
    expect(ornate.history.getState()).toMatchObject({ undoDepth: 2, undoLabel: "Show unit" });
  });

  it("records nothing when no tag changes", () => {
    const a = chip("a");
    ornate.history.rebase();
    expect(setTagUnitVisibility(ornate, [a], true)).toBe(false);
    expect(setTagUnitVisibility(ornate, [add("plain")], false)).toBe(false);
    expect(ornate.history.getState().undoDepth).toBe(0);
  });

  it("leaves locked tags alone and explains why when every tag is locked", () => {
    const open = chip("open");
    const locked = chip("locked", { locked: true });
    ornate.history.rebase();

    expect(tagUnitDisabledReason(ornate, [open, locked])).toBeUndefined();
    expect(tagUnitDisabledReason(ornate, [locked])).toBe(LOCKED_REASON);
    setTagUnitVisibility(ornate, [open, locked], false);
    expect(open.attrs.hideUnit).toBe(true);
    expect(locked.attrs).not.toHaveProperty("hideUnit");
    expect(setTagUnitVisibility(ornate, [locked], false)).toBe(false);
  });

  it("is blocked for viewers", () => {
    const a = chip("a");
    ornate.history.rebase();
    ornate.setReadOnly(true);
    expect(tagUnitDisabledReason(ornate, [a])).toBe(VIEW_ONLY_REASON);
    expect(setTagUnitVisibility(ornate, [a], false)).toBe(false);
    expect(a.attrs).not.toHaveProperty("hideUnit");
  });
});
