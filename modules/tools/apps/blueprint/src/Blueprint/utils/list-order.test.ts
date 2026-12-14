import { describe, expect, it } from "vitest";
import {
  keepOnScreenOrder,
  nextDisplayOrder,
  sortByListOrder,
  sortByNameThenId,
  sortInstanceRows,
} from "./list-order";

describe("sortByNameThenId", () => {
  it("orders by name, case-insensitive and numeric, then by id for equal names", () => {
    const rows = [
      { id: "b", name: "Group 10" },
      { id: "z", name: "group 2" },
      { id: "a", name: "Group 2" },
      { id: "c" },
    ];
    expect(sortByNameThenId(rows).map((r) => r.id)).toEqual(["c", "a", "z", "b"]);
    // Same result whatever order the server returned.
    expect(sortByNameThenId([...rows].reverse()).map((r) => r.id)).toEqual(["c", "a", "z", "b"]);
  });
});

describe("sortByListOrder", () => {
  it("follows the list and puts unknown ids last, by id", () => {
    const list = [{ id: "g3" }, { id: "g1" }, { id: "g2" }];
    expect(sortByListOrder(["x", "g2", "g1", "a", "g3"], (id) => id, list)).toEqual([
      "g3",
      "g1",
      "g2",
      "a",
      "x",
    ]);
  });
});

describe("nextDisplayOrder", () => {
  it("is one past the largest order, not the list length (stale, sparse orders collide)", () => {
    expect(nextDisplayOrder([{ displayOrder: 0 }, { displayOrder: 7 }, {}])).toBe(8);
    expect(nextDisplayOrder([{}, {}])).toBe(2);
    expect(nextDisplayOrder([])).toBe(0);
    expect(nextDisplayOrder(undefined)).toBe(0);
  });
});

describe("keepOnScreenOrder", () => {
  it("keeps the shown order for known ids and appends new ones in incoming order", () => {
    const incoming = [{ id: "c" }, { id: "new-1" }, { id: "a" }, { id: "b" }, { id: "new-2" }];
    const onScreen = [{ id: "a" }, { id: "b" }, { id: "gone" }, { id: "c" }];
    expect(keepOnScreenOrder(incoming, onScreen).map((r) => r.id)).toEqual([
      "a",
      "b",
      "c",
      "new-1",
      "new-2",
    ]);
  });

  it("returns the incoming list itself when nothing moves", () => {
    const incoming = [{ id: "a" }, { id: "b" }];
    expect(keepOnScreenOrder(incoming, [{ id: "a" }, { id: "b" }])).toBe(incoming);
    expect(keepOnScreenOrder(incoming, undefined)).toBe(incoming);
  });
});

describe("sortInstanceRows", () => {
  it("breaks ties (and orders an unsorted table) by space and externalId", () => {
    const rows = [
      { space: "s2", externalId: "a", v: 1 },
      { space: "s1", externalId: "b", v: 1 },
      { space: "s1", externalId: "a", v: 2 },
    ];
    expect(sortInstanceRows(rows).map((r) => `${r.space}/${r.externalId}`)).toEqual([
      "s1/a",
      "s1/b",
      "s2/a",
    ]);
    expect(
      sortInstanceRows(rows, (a, b) => a.v - b.v).map((r) => `${r.space}/${r.externalId}`)
    ).toEqual(["s1/b", "s2/a", "s1/a"]);
  });
});
