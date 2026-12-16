import { afterEach, describe, expect, it, vi } from "vitest";

import { createLogger } from "./logger";

describe("createLogger", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it("forwards warn output in production builds", () => {
    vi.stubEnv("DEV", false);
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    const log = createLogger("test-ns");

    log.warn("disk almost full");

    expect(warnSpy).toHaveBeenCalledWith("[test-ns]", "disk almost full");
    warnSpy.mockRestore();
  });

  it("logs debug and info only in dev builds", async () => {
    vi.stubEnv("DEV", true);
    vi.resetModules();
    const { createLogger: createDevLogger } = await import("./logger");
    const debugSpy = vi.spyOn(console, "debug").mockImplementation(() => {});
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    const log = createDevLogger("dev-ns");

    log.debug("trace");
    log.info("status");

    expect(debugSpy).toHaveBeenCalledWith("[dev-ns]", "trace");
    expect(infoSpy).toHaveBeenCalledWith("[dev-ns]", "status");
    debugSpy.mockRestore();
    infoSpy.mockRestore();
  });

  it("suppresses debug and info in production builds", async () => {
    vi.stubEnv("DEV", false);
    vi.resetModules();
    const { createLogger: createProdLogger } = await import("./logger");
    const debugSpy = vi.spyOn(console, "debug").mockImplementation(() => {});
    const infoSpy = vi.spyOn(console, "info").mockImplementation(() => {});
    const log = createProdLogger("prod-ns");

    log.debug("hidden");
    log.info("hidden");

    expect(debugSpy).not.toHaveBeenCalled();
    expect(infoSpy).not.toHaveBeenCalled();
    debugSpy.mockRestore();
    infoSpy.mockRestore();
  });

  it("forwards error output in production builds", () => {
    vi.stubEnv("DEV", false);
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const log = createLogger("err-ns");
    const err = new Error("boom");

    log.error("failed", err);

    expect(errorSpy).toHaveBeenCalledWith("[err-ns]", "failed", err);
    errorSpy.mockRestore();
  });
});
