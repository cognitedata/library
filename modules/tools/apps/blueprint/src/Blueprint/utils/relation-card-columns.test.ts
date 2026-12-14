import { describe, expect, it } from "vitest";
import { resolveRelationDisplayColumns } from "./relation-card-columns";

describe("resolveRelationDisplayColumns", () => {
  it("returns columns that exist in available", () => {
    expect(resolveRelationDisplayColumns(["name"], ["externalId", "name"])).toEqual(["name"]);
  });

  it("excludes requested columns not on the view", () => {
    expect(resolveRelationDisplayColumns(["name"], ["externalId", "title"])).toEqual([]);
  });

  it("returns verbatim columns when present", () => {
    expect(resolveRelationDisplayColumns(["status"], ["externalId", "status"])).toEqual(["status"]);
  });

  it("preserves order and dedupes", () => {
    expect(
      resolveRelationDisplayColumns(
        ["externalId", "name", "description", "name"],
        ["externalId", "name", "description"]
      )
    ).toEqual(["externalId", "name", "description"]);
  });
});
