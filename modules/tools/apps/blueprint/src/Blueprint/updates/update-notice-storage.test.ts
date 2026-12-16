import { beforeEach, describe, expect, it, vi } from "vitest";

import {
  pruneDeclinedUpdates,
  readDeclinedUpdates,
  writeDeclinedUpdates,
} from "./update-notice-storage";

describe("declined updates storage", () => {
  beforeEach(() => {
    localStorage.clear();
  });

  it("keeps the declined changes per project and blueprint across sessions", () => {
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual([]);

    writeDeclinedUpdates("proj", "bp-1", new Set(["b", "a"]));
    writeDeclinedUpdates("proj", "bp-2", new Set(["c"]));
    writeDeclinedUpdates("other", "bp-1", new Set(["d"]));
    sessionStorage.clear();

    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual(["a", "b"]);
    expect([...readDeclinedUpdates("proj", "bp-2")]).toEqual(["c"]);
    expect([...readDeclinedUpdates("other", "bp-1")]).toEqual(["d"]);
    expect(localStorage.getItem("bp_updates_declined_proj_bp-1")).toBe('["a","b"]');
  });

  it("removes the entry when nothing is declined any more", () => {
    writeDeclinedUpdates("proj", "bp-1", new Set(["a"]));
    writeDeclinedUpdates("proj", "bp-1", new Set());
    expect(localStorage.getItem("bp_updates_declined_proj_bp-1")).toBeNull();
  });

  it("ignores stored values that aren't a list of ids", () => {
    localStorage.setItem("bp_updates_declined_proj_bp-1", "not json");
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual([]);
    localStorage.setItem("bp_updates_declined_proj_bp-1", '{"a":1}');
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual([]);
    localStorage.setItem("bp_updates_declined_proj_bp-1", '["a",1,null,"b"]');
    expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual(["a", "b"]);
  });

  it("works without storage", () => {
    const getItem = vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("denied");
    });
    const setItem = vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new Error("denied");
    });
    try {
      expect([...readDeclinedUpdates("proj", "bp-1")]).toEqual([]);
      expect(() => writeDeclinedUpdates("proj", "bp-1", new Set(["a"]))).not.toThrow();
    } finally {
      getItem.mockRestore();
      setItem.mockRestore();
    }
  });

  it("drops the declined changes that are no longer found, and nothing else", () => {
    const declined = new Set(["a", "b", "c"]);

    expect([...pruneDeclinedUpdates(declined, new Set(["b", "x"]))]).toEqual(["b"]);
    expect(pruneDeclinedUpdates(declined, new Set(["a", "b", "c", "d"]))).toBe(declined);
  });

  it("keeps the declined changes of what could not be looked for", () => {
    const declined = new Set([
      "a|annotations:added|1",
      "b|annotations:added|2",
      "c|annotations:added|3",
    ]);

    const kept = pruneDeclinedUpdates(declined, new Set(["c|annotations:added|3"]), (id) =>
      id.startsWith("a|annotations:")
    );

    expect([...kept]).toEqual(["a|annotations:added|1", "c|annotations:added|3"]);
    expect(pruneDeclinedUpdates(declined, new Set(), (id) => id.length > 0)).toBe(declined);
  });
});
