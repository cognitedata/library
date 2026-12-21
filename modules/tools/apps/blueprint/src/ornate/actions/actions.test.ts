import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { CogniteOrnate } from "../ornate";
import { Rect } from "../shapes";
import {
  NOTHING_SELECTED_REASON,
  NOTHING_TO_PASTE_REASON,
  VIEW_ONLY_REASON,
  getActionAvailability,
} from "./availability";
import { clearClipboard } from "./clipboard";
import { executeCopy, executePaste } from "./execute";

const add = (o: CogniteOrnate, id: string) =>
  o.addShape([new Rect({ id, x: 0, y: 0, width: 50, height: 50 })]);
const node = (o: CogniteOrnate, id: string) => o.getNodeById(id, { silent: true }) as Konva.Node;

describe("canvas actions", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("actions-host");
    ornate = new CogniteOrnate({ container: "#actions-host" });
    ornate.history.rebase();
    clearClipboard();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("reports disabled reasons for empty selection, empty clipboard, and view-only mode", () => {
    add(ornate, "a");
    expect(getActionAvailability(ornate, [], "copy")).toEqual({
      enabled: false,
      reason: NOTHING_SELECTED_REASON,
    });
    expect(getActionAvailability(ornate, [], "paste")).toEqual({
      enabled: false,
      reason: NOTHING_TO_PASTE_REASON,
    });

    ornate.readOnly = true;
    for (const action of ["cut", "paste", "delete", "nudge", "front", "lock"] as const) {
      expect(
        getActionAvailability(ornate, [node(ornate, "a")], action, { canDelete: true })
      ).toEqual({
        enabled: false,
        reason: VIEW_ONLY_REASON,
      });
    }
  });

  it("copies and pastes a shape", () => {
    add(ornate, "a");
    executeCopy(ornate, [node(ornate, "a")]);
    executePaste(ornate);
    const serializable = ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize);
    expect(serializable.length).toBe(2);
  });
});
