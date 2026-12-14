/** Runs async jobs with at most `max` in flight; the rest wait in order. */
export function createLimiter(max: number) {
  let active = 0;
  const waiting: Array<() => void> = [];

  const release = () => {
    active -= 1;
    waiting.shift()?.();
  };

  return function run<T>(job: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const start = () => {
        active += 1;
        job().then(resolve, reject).finally(release);
      };
      if (active < max) start();
      else waiting.push(start);
    });
  };
}

/** Rule Library rows load their group details through this: 4 reads at a time for the whole page. */
export const RULE_LIBRARY_DETAIL_CONCURRENCY = 4;
export const runLibraryDetailRead = createLimiter(RULE_LIBRARY_DETAIL_CONCURRENCY);
