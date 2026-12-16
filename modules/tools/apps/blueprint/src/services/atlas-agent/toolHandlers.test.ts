import { describe, expect, it } from "vitest";
import { unavailableClientToolResult } from "./toolHandlers";

describe("unavailableClientToolResult", () => {
  it("tells the agent the tool is not available", () => {
    expect(unavailableClientToolResult("run_python")).toEqual({
      ok: false,
      text: 'Client tool "run_python" is not available in this app.',
    });
  });
});
