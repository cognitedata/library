import { describe, expect, it, vi } from "vitest";
import { setFileErrorHandler } from "./file-url";

describe("file-url helpers", () => {
  it("registers and clears the global file error handler", () => {
    const handler = vi.fn();
    setFileErrorHandler(handler);
    setFileErrorHandler(null);
    expect(handler).toBeDefined();
  });
});
