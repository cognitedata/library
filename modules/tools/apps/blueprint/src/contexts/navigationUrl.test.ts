import {
  BLUEPRINT_ID_QUERY_PARAM,
  buildNavigationSearch,
  parseNavigationFromSearch,
} from "@/contexts/navigationUrl";
import { describe, expect, it } from "vitest";

describe("navigationUrl", () => {
  it("parses blueprintId from search params", () => {
    expect(
      parseNavigationFromSearch("?cluster=az-eastus-1.cognitedata.com&blueprintId=bp-123")
    ).toEqual({
      page: "blueprint",
      blueprintId: "bp-123",
    });
  });

  it("parses non-home page param when blueprintId is absent", () => {
    expect(parseNavigationFromSearch("?page=settings&cluster=x")).toEqual({
      page: "settings",
      blueprintId: null,
    });
  });

  it("defaults to home when no routing params are present", () => {
    expect(parseNavigationFromSearch("?cluster=x&workspace=flows")).toEqual({
      page: "home",
      blueprintId: null,
    });
  });

  it("builds blueprint search while preserving cluster and workspace", () => {
    const next = buildNavigationSearch(
      "?cluster=az-eastus-1.cognitedata.com&workspace=flows",
      "blueprint",
      "bp-alpha"
    );
    const params = new URLSearchParams(next.slice(1));
    expect(params.get("cluster")).toBe("az-eastus-1.cognitedata.com");
    expect(params.get("workspace")).toBe("flows");
    expect(params.get(BLUEPRINT_ID_QUERY_PARAM)).toBe("bp-alpha");
    expect(params.get("page")).toBeNull();
  });

  it("builds settings page search and clears blueprintId", () => {
    const next = buildNavigationSearch("?blueprintId=old&cluster=x", "settings", null);
    const params = new URLSearchParams(next.slice(1));
    expect(params.get("page")).toBe("settings");
    expect(params.get(BLUEPRINT_ID_QUERY_PARAM)).toBeNull();
    expect(params.get("cluster")).toBe("x");
  });

  it("clears routing params for home", () => {
    const next = buildNavigationSearch("?blueprintId=old&page=reports", "home", null);
    expect(next).toBe("");
  });
});
