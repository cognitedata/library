import { describe, expect, it } from "vitest";
import {
  keepOnScreenOrder,
  nextDisplayOrder,
  sortByListOrder,
  sortByNameThenId,
  sortInstanceRows,
} from "./list-order";

describe("list-order", () => {
  it("orders by name case-insensitively and numerically, then by id", () => {
    const rows = [
      { id: "b", name: "Group 10" },
      { id: "z", name: "group 2" },
      { id: "a", name: "Group 2" },
      { id: "c" },
    ];
    expect(sortByNameThenId(rows).map((r) => r.id)).toEqual(["c", "a", "z", "b"]);
  });

  it("follows list order and puts unknown ids last", () => {
    expect(
      sortByListOrder(["x", "g2", "g1", "a", "g3"], (id) => id, [
        { id: "g3" },
        { id: "g1" },
        { id: "g2" },
      ])
    ).toEqual(["g3", "g1", "g2", "a", "x"]);
  });

  it("computes nextDisplayOrder and preserves on-screen order", () => {
    expect(nextDisplayOrder([{ displayOrder: 0 }, { displayOrder: 7 }, {}])).toBe(8);
    expect(nextDisplayOrder([])).toBe(0);
    const incoming = [{ id: "c" }, { id: "new-1" }, { id: "a" }];
    expect(keepOnScreenOrder(incoming, [{ id: "a" }, { id: "c" }]).map((r) => r.id)).toEqual([
      "a",
      "c",
      "new-1",
    ]);
  });

  it("sorts instance rows by space and externalId as tie-breaker", () => {
    const rows = [
      { space: "s2", externalId: "a", v: 1 },
      { space: "s1", externalId: "b", v: 1 },
      { space: "s1", externalId: "a", v: 2 },
    ];
    expect(
      sortInstanceRows(rows, (a, b) => a.v - b.v).map((r) => `${r.space}/${r.externalId}`)
    ).toEqual(["s1/b", "s2/a", "s1/a"]);
  });
});
