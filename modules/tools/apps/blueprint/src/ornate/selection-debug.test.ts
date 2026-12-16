import { afterEach, describe, expect, it, vi } from "vitest";

import { isOrnateSelectionDebugEnabled } from "./selection-debug";

describe("isOrnateSelectionDebugEnabled", () => {
  afterEach(() => {
    window.localStorage.removeItem("ORNATE_SELECTION_DEBUG");
    vi.unstubAllEnvs();
  });

  it("returns true when localStorage flag is set", () => {
    vi.stubEnv("DEV", false);
    window.localStorage.setItem("ORNATE_SELECTION_DEBUG", "1");
    expect(isOrnateSelectionDebugEnabled()).toBe(true);
  });

  it("returns false when flag is absent and not in dev mode", () => {
    vi.stubEnv("DEV", false);
    expect(isOrnateSelectionDebugEnabled()).toBe(false);
  });

  it("returns true in dev mode without localStorage flag", () => {
    vi.stubEnv("DEV", true);
    expect(isOrnateSelectionDebugEnabled()).toBe(true);
  });

  it("falls back to dev mode when localStorage access throws", () => {
    vi.stubEnv("DEV", true);
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("storage blocked");
    });
    expect(isOrnateSelectionDebugEnabled()).toBe(true);
  });

  it("returns false when localStorage throws outside dev mode", () => {
    vi.stubEnv("DEV", false);
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("storage blocked");
    });
    expect(isOrnateSelectionDebugEnabled()).toBe(false);
  });

  it("returns false when window is undefined", async () => {
    const originalWindow = globalThis.window;
    vi.stubGlobal("window", undefined);
    vi.resetModules();
    const { isOrnateSelectionDebugEnabled: check } = await import("./selection-debug");
    expect(check()).toBe(false);
    vi.stubGlobal("window", originalWindow);
    vi.resetModules();
  });
});
