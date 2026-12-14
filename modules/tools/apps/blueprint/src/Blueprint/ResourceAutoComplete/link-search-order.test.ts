import {
  dedupeInstances,
  matchRank,
  matchesQueryLocally,
  orderMatches,
} from "@/Blueprint/ResourceAutoComplete/link-search-order";
import { describe, expect, it } from "vitest";

describe("matchRank", () => {
  it("ranks exact, starts-with, contains, description, other", () => {
    expect(matchRank("pump", { name: "PUMP" })).toBe(0);
    expect(matchRank("pump", { name: "x", externalId: "Pump" })).toBe(0);
    expect(matchRank("pump", { name: "Pump 1" })).toBe(1);
    expect(matchRank("pump", { name: "Main pump" })).toBe(2);
    expect(matchRank("pump", { name: "x", aliases: ["the-pump"] })).toBe(2);
    expect(matchRank("pump", { name: "x", description: "A pump" })).toBe(3);
    expect(matchRank("pump", { name: "valve" })).toBe(4);
  });
});

describe("matchesQueryLocally", () => {
  it("needs every word somewhere in the record", () => {
    const fields = { name: "Feed cooler", externalId: "E-401A", description: "shell" };
    expect(matchesQueryLocally("cooler e-401a", fields)).toBe(true);
    expect(matchesQueryLocally("cooler zzz", fields)).toBe(false);
    expect(matchesQueryLocally("  ", fields)).toBe(false);
  });
});

describe("dedupeInstances", () => {
  it("keeps same name with different external ids", () => {
    const items = [
      { space: "s", externalId: "a", name: "P" },
      { space: "s", externalId: "b", name: "P" },
    ];
    expect(dedupeInstances(items)).toHaveLength(2);
  });

  it("keeps same external id in different spaces", () => {
    const items = [
      { space: "s1", externalId: "a" },
      { space: "s2", externalId: "a" },
    ];
    expect(dedupeInstances(items)).toHaveLength(2);
  });

  it("keeps external ids that differ only by case", () => {
    const items = [
      { space: "s", externalId: "ABC" },
      { space: "s", externalId: "abc" },
    ];
    expect(dedupeInstances(items)).toHaveLength(2);
  });

  it("keeps the richer copy of a true duplicate", () => {
    const items = [
      { space: "s", externalId: "a", description: "" },
      { space: "s", externalId: "a", description: "Feed cooler", aliases: ["x"] },
      { space: "s", externalId: "a" },
    ];
    expect(dedupeInstances(items)).toEqual([items[1]]);
  });
});

describe("orderMatches", () => {
  it("orders by usage group, then match rank, then incoming order", () => {
    const items = [
      { id: "rest-contains", group: 2, rank: 2 },
      { id: "rest-exact", group: 2, rank: 0 },
      { id: "tagged-starts", group: 1, rank: 1 },
      { id: "sheet-other", group: 0, rank: 4 },
      { id: "tagged-starts-later", group: 1, rank: 1 },
    ] as const;
    const ordered = orderMatches(
      [...items],
      (item) => item.group,
      (item) => item.rank
    );
    expect(ordered.map((item) => item.id)).toEqual([
      "sheet-other",
      "tagged-starts",
      "tagged-starts-later",
      "rest-exact",
      "rest-contains",
    ]);
  });
});
