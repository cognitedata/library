/**
 * REGRESSION: homepage hover must not trigger blueprint definition prefetch (full DMS load).
 *
 * History:
 * - Hover prefetch called `blueprintService.load()` (~7+ instances/list per hover).
 * - Fix 1 (retry: 0 + in-flight guard) stopped 429 retry storms but each hover still ran a full load.
 * - Blueprint page uses `refetchOnMount: "always"`, so prefetch did not skip open-time network.
 * - Fix: disable hover prefetch network — `scheduleBlueprintHoverPrefetch` is a no-op.
 *
 * LOCK: `useHomeViewModel.scheduleBlueprintHoverPrefetch` must not call `prefetchQuery` or `load(`.
 */

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const homeViewModelSource = readFileSync(
  join(dirname(fileURLToPath(import.meta.url)), "../Blueprint/hooks/useHomeViewModel.ts"),
  "utf8"
);

describe("hover prefetch — no network on homepage row hover", () => {
  it("scheduleBlueprintHoverPrefetch does not call prefetchQuery", () => {
    const fnBody = homeViewModelSource.split("scheduleBlueprintHoverPrefetch")[1] ?? "";
    expect(fnBody).not.toContain("prefetchQuery");
  });

  it("scheduleBlueprintHoverPrefetch does not call blueprintService.load", () => {
    const fnBody = homeViewModelSource.split("scheduleBlueprintHoverPrefetch")[1] ?? "";
    expect(fnBody).not.toMatch(/blueprintService\.load\(/);
  });
});
