import { describe, expect, it } from "vitest";
import {
  applyListCap,
  applyListPage,
  buildListTruncationMeta,
  parseListLimitArg,
} from "./listTruncation";
import {
  REPORT_ASSET_ALERTING_SHAPES_CAP,
  REPORT_TIMESERIES_ALERTING_SHAPES_CAP,
} from "./reportAlertingShapes";

describe("listTruncation", () => {
  it("report alerting caps are independent per resource type", () => {
    expect(REPORT_ASSET_ALERTING_SHAPES_CAP).toBe(1000);
    expect(REPORT_TIMESERIES_ALERTING_SHAPES_CAP).toBe(2000);
  });

  it("applyListCap returns all items when under cap", () => {
    const result = applyListCap(["a", "b", "c"], 10);
    expect(result.items).toEqual(["a", "b", "c"]);
    expect(result.totalCount).toBe(3);
    expect(result.returnedCount).toBe(3);
    expect(result.truncated).toBe(false);
    expect(result.cap).toBeUndefined();
  });

  it("applyListCap truncates and sets cap when over limit", () => {
    const items = Array.from({ length: 150 }, (_, i) => i);
    const result = applyListCap(items, 50);
    expect(result.items).toHaveLength(50);
    expect(result.items[0]).toBe(0);
    expect(result.items[49]).toBe(49);
    expect(result.totalCount).toBe(150);
    expect(result.returnedCount).toBe(50);
    expect(result.truncated).toBe(true);
    expect(result.cap).toBe(50);
  });

  it("buildListTruncationMeta marks partial returns", () => {
    expect(buildListTruncationMeta(347, 100, 100)).toEqual({
      totalCount: 347,
      returnedCount: 100,
      truncated: true,
      cap: 100,
    });
  });

  it("parseListLimitArg clamps to max and uses default", () => {
    expect(parseListLimitArg({}, 200, 200)).toBe(200);
    expect(parseListLimitArg({ limit: 50 }, 200, 200)).toBe(50);
    expect(parseListLimitArg({ limit: 999 }, 200, 200)).toBe(200);
    expect(parseListLimitArg({ limit: 0 }, 200, 200)).toBe(200);
  });

  it("applyListPage returns first page with nextOffset when more items remain", () => {
    const items = Array.from({ length: 250 }, (_, i) => i);
    const page = applyListPage(items, 200, 0);
    expect(page.items).toHaveLength(200);
    expect(page.offset).toBe(0);
    expect(page.totalCount).toBe(250);
    expect(page.returnedCount).toBe(200);
    expect(page.truncated).toBe(true);
    expect(page.nextOffset).toBe(200);
    expect(page.cap).toBe(200);
  });

  it("applyListPage returns final page without nextOffset", () => {
    const items = Array.from({ length: 250 }, (_, i) => i);
    const page = applyListPage(items, 200, 200);
    expect(page.items).toHaveLength(50);
    expect(page.offset).toBe(200);
    expect(page.truncated).toBe(false);
    expect(page.nextOffset).toBeUndefined();
  });
});
