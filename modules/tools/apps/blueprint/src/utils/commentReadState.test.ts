import { beforeEach, describe, expect, it } from "vitest";

import {
  getActivityLastChecked,
  getBlueprintCommentsLastSeen,
  getLastSeenShape,
  isCommentAcknowledged,
  markActivityChecked,
  markBlueprintCommentsSeen,
  markCommentAcknowledged,
  markShapeSeen,
} from "./commentReadState";

const ACK_PREFIX = "bp_comment_ack_";

describe("commentReadState — comment acknowledgment", () => {
  const commentExternalId = "test_comment_ack_unit";

  beforeEach(() => {
    localStorage.clear();
  });

  it("isCommentAcknowledged is false before markCommentAcknowledged", () => {
    expect(isCommentAcknowledged(commentExternalId)).toBe(false);
  });

  it("isCommentAcknowledged is true after markCommentAcknowledged", () => {
    markCommentAcknowledged(commentExternalId);
    expect(isCommentAcknowledged(commentExternalId)).toBe(true);
    expect(localStorage.getItem(`${ACK_PREFIX}${commentExternalId}`)).toMatch(/^\d+$/);
  });
});

describe("commentReadState — shape and blueprint seen markers", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it("stores and reads shape-level last seen timestamps", () => {
    markShapeSeen("bp-1", "shape-1", 1234);
    expect(getLastSeenShape("bp-1", "shape-1")).toBe(1234);
    expect(getLastSeenShape("bp-1", "missing")).toBeNull();
  });

  it("returns null for non-finite shape seen value", () => {
    localStorage.setItem("bp_comment_seen_shape_bp-1_shape-1", "NaN");
    expect(getLastSeenShape("bp-1", "shape-1")).toBeNull();
  });

  it("stores and reads blueprint-level comment seen timestamps", () => {
    markBlueprintCommentsSeen("bp-1", 5678);
    expect(getBlueprintCommentsLastSeen("bp-1")).toBe(5678);
  });

  it("returns null for non-finite blueprint seen value", () => {
    localStorage.setItem("bp_comment_seen_bp_bp-1", "not-a-number");
    expect(getBlueprintCommentsLastSeen("bp-1")).toBeNull();
  });

  it("tracks activity feed last checked timestamp", () => {
    expect(getActivityLastChecked()).toBe(0);
    markActivityChecked();
    expect(getActivityLastChecked()).toBeGreaterThan(0);
  });

  it("returns 0 for non-finite activity last checked value", () => {
    localStorage.setItem("bp_comment_activity_last_checked", "Infinity");
    expect(getActivityLastChecked()).toBe(0);
  });
});
