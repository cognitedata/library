/**
 * REGRESSION: skipped blueprint saves must not report success to navigation guards.
 *
 * HAR 2026-07-23: user added a file, saw saving overlay, left home — no instances upsert
 * in network log (only lastOpened-only writes). DMS used to return a reference on skip paths.
 */

import {
  BlueprintSaveSkippedError,
  isBlueprintSaveSkippedError,
} from "@/Blueprint/service/cdf-error-utils";
import { describe, expect, it } from "vitest";

describe("BlueprintSaveSkippedError", () => {
  it("is detected by type guard", () => {
    const err = new BlueprintSaveSkippedError("Skipping save: canvas export looks incomplete");
    expect(isBlueprintSaveSkippedError(err)).toBe(true);
    expect(isBlueprintSaveSkippedError(new Error("other"))).toBe(false);
  });
});
