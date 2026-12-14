import type { BlueprintComment } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import { flattenCommentThreadForSummarize } from "./commentThreadSummarize";

function comment(
  partial: Partial<BlueprintComment> & Pick<BlueprintComment, "externalId">
): BlueprintComment {
  return {
    blueprintExternalId: "bp",
    shapeId: "s1",
    parentCommentExternalId: null,
    text: "hello",
    authorEmail: "a@x.com",
    createdAt: "2026-01-01T00:00:00Z",
    mentionedEmails: [],
    resolved: false,
    ...partial,
  };
}

describe("flattenCommentThreadForSummarize", () => {
  it("includes resource line and caps long root text", () => {
    const long = "x".repeat(500);
    const roots = [comment({ externalId: "r1", text: long })];
    const out = flattenCommentThreadForSummarize(roots, new Map(), "Asset A");
    expect(out).toContain("Resource: Asset A");
    expect(out.length).toBeLessThanOrEqual(7000);
    expect(out).toContain("…");
  });

  it("marks resolved comments", () => {
    const roots = [comment({ externalId: "r1", text: "done", resolved: true })];
    const out = flattenCommentThreadForSummarize(roots, new Map(), undefined);
    expect(out).toContain("(resolved)");
  });

  it("appends truncation notice when more than MAX_ROOTS roots", () => {
    const roots = Array.from({ length: 25 }, (_, i) =>
      comment({ externalId: `r${i}`, text: "msg" })
    );
    const out = flattenCommentThreadForSummarize(roots, new Map(), undefined);
    expect(out).toContain("[Thread truncated");
    expect(out).toContain("omitted]");
  });

  it("truncates body at TOTAL_CAP and appends ellipsis", () => {
    const long = "y".repeat(400);
    const roots = Array.from({ length: 20 }, (_, i) =>
      comment({ externalId: `r${i}`, text: long })
    );
    const out = flattenCommentThreadForSummarize(roots, new Map(), undefined);
    expect(out.length).toBeLessThanOrEqual(6200);
    expect(out).toContain("…");
  });

  it("counts omitted replies toward truncation notice", () => {
    const roots = [comment({ externalId: "r1", text: "root" })];
    const replies = Array.from({ length: 12 }, (_, i) =>
      comment({
        externalId: `rep${i}`,
        parentCommentExternalId: "r1",
        text: `reply ${i}`,
      })
    );
    const out = flattenCommentThreadForSummarize(roots, new Map([["r1", replies]]), undefined);
    expect(out).toContain("[Thread truncated");
    expect(out).toContain("omitted]");
  });

  it("ignores blank resource label", () => {
    const out = flattenCommentThreadForSummarize([comment({ externalId: "r1" })], new Map(), "   ");
    expect(out).not.toContain("Resource:");
  });

  it("nests replies under roots", () => {
    const roots = [comment({ externalId: "root1", text: "root" })];
    const replies = new Map<string, BlueprintComment[]>([
      [
        "root1",
        [
          comment({
            externalId: "rep1",
            parentCommentExternalId: "root1",
            text: "reply body",
            authorEmail: "b@x.com",
          }),
        ],
      ],
    ]);
    const out = flattenCommentThreadForSummarize(roots, replies, undefined);
    expect(out).toContain("[Root]");
    expect(out).toContain("[Reply]");
    expect(out).toContain("reply body");
  });
});
