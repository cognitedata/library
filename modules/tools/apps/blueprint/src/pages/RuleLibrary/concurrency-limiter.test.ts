import { describe, expect, it } from "vitest";
import { createLimiter } from "./concurrency-limiter";

describe("createLimiter", () => {
  it("never runs more than max jobs at once and finishes them all", async () => {
    const run = createLimiter(4);
    let active = 0;
    let peak = 0;
    const releases: Array<() => void> = [];
    const jobs = Array.from({ length: 10 }, (_, i) =>
      run(
        () =>
          new Promise<number>((resolve) => {
            active += 1;
            peak = Math.max(peak, active);
            releases.push(() => {
              active -= 1;
              resolve(i);
            });
          })
      )
    );
    await Promise.resolve();
    expect(releases).toHaveLength(4);
    while (releases.length > 0) {
      releases.shift()?.();
      await Promise.resolve();
      await Promise.resolve();
    }
    expect(await Promise.all(jobs)).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    expect(peak).toBe(4);
  });

  it("keeps going after a job fails", async () => {
    const run = createLimiter(1);
    const failed = run(() => Promise.reject(new Error("no")));
    const ok = run(() => Promise.resolve("fine"));
    await expect(failed).rejects.toThrow("no");
    await expect(ok).resolves.toBe("fine");
  });
});
