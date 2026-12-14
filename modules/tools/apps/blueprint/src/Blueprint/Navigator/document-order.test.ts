import { describe, expect, it } from "vitest";
import { orderDocumentsByPage } from "./document-order";

describe("orderDocumentsByPage", () => {
  it("sorts pages 2,5,6,4,1,3 into 1..6 for a single document", () => {
    const input = [
      { dedupeKey: "doc-1", page: 2 },
      { dedupeKey: "doc-1", page: 5 },
      { dedupeKey: "doc-1", page: 6 },
      { dedupeKey: "doc-1", page: 4 },
      { dedupeKey: "doc-1", page: 1 },
      { dedupeKey: "doc-1", page: 3 },
    ];

    const result = orderDocumentsByPage(input);

    expect(result.map((r) => r.page)).toEqual([1, 2, 3, 4, 5, 6]);
  });

  it("sorts two interleaved documents (A p2, B p1, A p1, B p3, A p3) -> A1, A2, A3, B1, B3 with A first", () => {
    const input = [
      { id: "a2", dedupeKey: "A", page: 2 },
      { id: "b1", dedupeKey: "B", page: 1 },
      { id: "a1", dedupeKey: "A", page: 1 },
      { id: "b3", dedupeKey: "B", page: 3 },
      { id: "a3", dedupeKey: "A", page: 3 },
    ];

    const result = orderDocumentsByPage(input);

    expect(result.map((r) => `${r.dedupeKey}${r.page}`)).toEqual(["A1", "A2", "A3", "B1", "B3"]);
  });

  it("preserves unchanged order for single-page docs", () => {
    const input = [
      { id: "doc-c", dedupeKey: "C", page: 1 },
      { id: "doc-a", dedupeKey: "A", page: 1 },
      { id: "doc-b", dedupeKey: "B", page: 1 },
    ];

    const result = orderDocumentsByPage(input);

    expect(result.map((r) => r.dedupeKey)).toEqual(["C", "A", "B"]);
  });

  it("stably preserves original order for identical page numbers within a document", () => {
    const input = [
      { id: "first-p1", dedupeKey: "doc-1", page: 1 },
      { id: "second-p1", dedupeKey: "doc-1", page: 1 },
      { id: "first-p2", dedupeKey: "doc-1", page: 2 },
    ];

    const result = orderDocumentsByPage(input);

    expect(result.map((r) => r.id)).toEqual(["first-p1", "second-p1", "first-p2"]);
  });

  it("handles empty array and single item array gracefully", () => {
    expect(orderDocumentsByPage([])).toEqual([]);
    const single = [{ dedupeKey: "doc-1", page: 1 }];
    expect(orderDocumentsByPage(single)).toEqual(single);
  });
});
