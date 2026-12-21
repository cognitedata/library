import {
  dedupeInstances,
  matchRank,
  matchesQueryLocally,
  orderMatches,
} from "@/Blueprint/ResourceAutoComplete/link-search-order";
import { describe, expect, it } from "vitest";

describe("link-search-order", () => {
  it("matchRank ranks exact, starts-with, contains, description, and other", () => {
    expect(matchRank("pump", { name: "PUMP" })).toBe(0);
    expect(matchRank("pump", { name: "Pump 1" })).toBe(1);
    expect(matchRank("pump", { name: "Main pump" })).toBe(2);
    expect(matchRank("pump", { name: "x", description: "A pump" })).toBe(3);
    expect(matchRank("pump", { name: "valve" })).toBe(4);
  });

  it("matchesQueryLocally requires every word", () => {
    const fields = { name: "Feed cooler", externalId: "E-401A", description: "shell" };
    expect(matchesQueryLocally("cooler e-401a", fields)).toBe(true);
    expect(matchesQueryLocally("cooler zzz", fields)).toBe(false);
    expect(matchesQueryLocally("  ", fields)).toBe(false);
  });

  it("dedupeInstances keeps distinct ids/spaces and picks richer duplicate", () => {
    const rich = { space: "s", externalId: "a", description: "Feed cooler", aliases: ["x"] };
    expect(
      dedupeInstances([
        { space: "s", externalId: "a", description: "" },
        rich,
        { space: "s2", externalId: "a" },
      ])
    ).toEqual([rich, { space: "s2", externalId: "a" }]);
  });

  it("orderMatches orders by usage group, match rank, then incoming order", () => {
    const items = [
      { id: "rest-contains", group: 2, rank: 2 },
      { id: "rest-exact", group: 2, rank: 0 },
      { id: "tagged-starts", group: 1, rank: 1 },
      { id: "sheet-other", group: 0, rank: 4 },
    ] as const;
    expect(
      orderMatches(
        [...items],
        (i) => i.group,
        (i) => i.rank
      ).map((i) => i.id)
    ).toEqual(["sheet-other", "tagged-starts", "rest-exact", "rest-contains"]);
  });
});
