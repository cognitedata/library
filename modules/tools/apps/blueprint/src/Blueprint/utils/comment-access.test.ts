import { canCommentWithAccess } from "@/Blueprint/utils/comment-access";
import { describe, expect, it } from "vitest";

describe("canCommentWithAccess", () => {
  it("returns false for NONE", () => {
    expect(canCommentWithAccess("NONE")).toBe(false);
  });

  it("returns true for READ", () => {
    expect(canCommentWithAccess("READ")).toBe(true);
  });

  it("returns true for WRITE", () => {
    expect(canCommentWithAccess("WRITE")).toBe(true);
  });
});
