import { mountOrnateContainer } from "@/test-utils/konva-mock";
import type Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { getSelectAllTargets } from "@/ornate/actions/execute";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";

import { deleteSelectedShapes } from "./delete-selected-shapes";

const HOSTS = 6;
const HOSTED_PER_HOST = 5;
const STANDALONE = 4;
const TOTAL = HOSTS + HOSTS * HOSTED_PER_HOST + STANDALONE;

describe("deleteSelectedShapes after undo", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("delete-history-host");
    ornate = new CogniteOrnate({ container: "#delete-history-host" });
    const hosts = Array.from(
      { length: HOSTS },
      (_, i) => new Rect({ id: `doc${i}`, x: i * 20, y: 0, width: 10, height: 10, name: "drawing" })
    );
    const hosted = hosts.flatMap((_, i) =>
      Array.from(
        { length: HOSTED_PER_HOST },
        (_, j) =>
          new Rect({
            id: `ann${i}-${j}-shape-doc${i}`,
            x: i * 20,
            y: 20 + j * 5,
            width: 2,
            height: 2,
            name: "drawing",
            parentFileId: `doc${i}`,
          })
      )
    );
    const standalone = Array.from(
      { length: STANDALONE },
      (_, i) => new Rect({ id: `solo${i}`, x: i * 20, y: 80, width: 5, height: 5, name: "drawing" })
    );
    ornate.addShape([...hosts, ...hosted, ...standalone]);
    ornate.history.rebase();
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  const mainChildren = () =>
    ornate.layers.main.getChildren().filter((c) => !c.attrs.preventSerialize);
  const remove = (nodes: Konva.Node[]) => deleteSelectedShapes(nodes, ornate, () => undefined);

  it("counts hosted shapes, and the same canvas gives the same count after undo", () => {
    const first = remove(getSelectAllTargets(ornate));
    expect(first.removedCount).toBe(TOTAL);
    expect(mainChildren()).toHaveLength(0);

    ornate.history.undo();
    expect(mainChildren()).toHaveLength(TOTAL);

    const second = remove(getSelectAllTargets(ornate));
    expect(second.removedCount).toBe(first.removedCount);
    expect(mainChildren()).toHaveLength(0);
  });

  it("does not depend on whether hosted shapes were part of the selection", () => {
    const everything = [...mainChildren()];
    const first = remove(everything);
    expect(first.removedCount).toBe(TOTAL);

    ornate.history.undo();
    const topLevelOnly = ornate.layers.main
      .getChildren()
      .filter((c) => c.attrs.parentFileId === undefined);
    expect(topLevelOnly).toHaveLength(HOSTS + STANDALONE);
    expect(remove([...topLevelOnly]).removedCount).toBe(TOTAL);
  });
});
