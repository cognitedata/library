import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { formatAbsoluteTimestamp, formatSavedAt } from "./datetime";

describe("datetime formatters", () => {
  const fixed = new Date("2026-01-15T14:30:00.000Z");

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(fixed);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("formats absolute timestamps with default and custom options", () => {
    expect(formatAbsoluteTimestamp(fixed.getTime())).toMatch(/2026/);
    expect(
      formatAbsoluteTimestamp(fixed, { year: "numeric", month: "2-digit", day: "2-digit" })
    ).toMatch(/2026/);
    expect(formatAbsoluteTimestamp(Number.NaN)).toMatch(/Invalid Date|2026/);
  });

  it("formats saved-at timestamps", () => {
    expect(formatSavedAt("2026-01-15T14:30:00.000Z")).toMatch(/2026/);
    expect(formatSavedAt(fixed.getTime())).toMatch(/2026/);
    expect(formatSavedAt(fixed)).toMatch(/2026/);
  });

  it("falls back to the current time for invalid saved-at values", () => {
    expect(formatSavedAt("not-a-date")).toMatch(/2026/);
    expect(formatSavedAt(new Date(Number.NaN))).toMatch(/2026/);
  });
});
