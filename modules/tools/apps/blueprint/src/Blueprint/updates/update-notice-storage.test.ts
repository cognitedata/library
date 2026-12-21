import { beforeEach, describe, expect, it } from "vitest";
import {
  pruneDeclinedUpdates,
  readDeclinedUpdates,
  writeDeclinedUpdates,
} from "./update-notice-storage";

describe("declined updates storage", () => {
  beforeEach(() => localStorage.clear());

  it("persists declined updates per project and blueprint and removes entry when cleared", () => {
    writeDeclinedUpdates("proj", "bp-1", new Set(["b", "a"]));
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual(["a", "b"]);
    writeDeclinedUpdates("proj", "bp-1", new Set());
    expect(localStorage.getItem("bp_updates_declined_proj_bp-1")).toBeNull();
  });

  it("ignores malformed storage values and prunes resolved ids while keeping unread ones", () => {
    localStorage.setItem("bp_updates_declined_proj_bp-1", "not json");
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual([]);

    const declined = new Set([
      "a|annotations:added|1",
      "b|annotations:added|2",
      "c|annotations:added|3",
    ]);
    const kept = pruneDeclinedUpdates(declined, new Set(["c|annotations:added|3"]), (id) =>
      id.startsWith("a|annotations:")
    );
    expect([...kept]).toEqual(["a|annotations:added|1", "c|annotations:added|3"]);
  });
});
