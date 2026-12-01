import { CogniteError, HttpError } from '@cognite/sdk';

export class AbortError extends Error {
  public constructor(message: string = 'Aborted') {
    super(message);
    this.name = 'AbortError';
  }
}

export const DEFAULT_CDF_MAX_RETRIES = 5;
export const DEFAULT_CDF_BASE_DELAY_MS = 250;
export const DEFAULT_CDF_MAX_DELAY_MS = 15_000;

export type CdfRetryDeps = {
  maxRetries?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  sleep?: (delayMs: number) => Promise<void>;
  random?: () => number;
};

type PendingTask<AsyncFn, AsyncFnResult> = {
  resolve: (result: AsyncFnResult) => void;
  reject: (error: unknown) => void;
  fn: AsyncFn;
  key?: string;
};

// CDF enforces a maximum of 8 concurrent instance_read requests per project.
// Stay at 6 to leave headroom for parallel fetch phases (details + limits).
const DEFAULT_MAX_CONCURRENT_TASKS = 6;

const defaultSleep = (delayMs: number): Promise<void> =>
  new Promise((resolve) => {
    setTimeout(resolve, delayMs);
  });

export function isCdfRateLimitError(error: unknown): boolean {
  if (error instanceof CogniteError || error instanceof HttpError) {
    return error.status === 429;
  }

  if (error && typeof error === 'object' && 'status' in error) {
    const status = (error as { status: unknown }).status;
    return status === 429;
  }

  return false;
}

export function calculateExponentialJitterDelayMs(
  retryCount: number,
  options: Pick<CdfRetryDeps, 'baseDelayMs' | 'maxDelayMs' | 'random'> = {},
): number {
  const baseDelayMs = options.baseDelayMs ?? DEFAULT_CDF_BASE_DELAY_MS;
  const maxDelayMs = options.maxDelayMs ?? DEFAULT_CDF_MAX_DELAY_MS;
  const random = options.random ?? Math.random;
  const cap = Math.min(maxDelayMs, baseDelayMs * 2 ** retryCount);

  return Math.floor(random() * cap);
}

function readHeader(headers: Record<string, string>, name: string): string | undefined {
  const target = name.toLowerCase();
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() === target) {
      return value;
    }
  }
  return undefined;
}

export function getRetryAfterDelayMs(error: unknown): number | undefined {
  if (!(error instanceof HttpError)) {
    return undefined;
  }

  const retryAfter = readHeader(error.headers, 'retry-after');
  if (retryAfter === undefined) {
    return undefined;
  }

  const delaySeconds = Number(retryAfter);
  if (!Number.isNaN(delaySeconds)) {
    return Math.max(0, delaySeconds * 1000);
  }

  const retryAt = Date.parse(retryAfter);
  if (!Number.isNaN(retryAt)) {
    return Math.max(0, retryAt - Date.now());
  }

  return undefined;
}

/**
 * Runs a CDF task with bounded retries on HTTP 429 responses.
 * Uses Retry-After when present; otherwise exponential backoff with full jitter.
 */
export async function executeWithCdfRetry<T>(
  fn: () => Promise<T>,
  deps: CdfRetryDeps = {},
): Promise<T> {
  const maxRetries = deps.maxRetries ?? DEFAULT_CDF_MAX_RETRIES;
  const sleep = deps.sleep ?? defaultSleep;
  let retryCount = 0;

  while (true) {
    try {
      return await fn();
    } catch (error) {
      if (!isCdfRateLimitError(error) || retryCount >= maxRetries) {
        throw error;
      }

      const retryAfterMs = getRetryAfterDelayMs(error);
      const delayMs =
        retryAfterMs ?? calculateExponentialJitterDelayMs(retryCount, deps);
      await sleep(delayMs);
      retryCount += 1;
    }
  }
}

export default class QueuedTaskRunner<
  AsyncFn extends () => Promise<AsyncFnResult>,
  AsyncFnResult = Awaited<ReturnType<AsyncFn>>,
> {
  private pendingTasks: PendingTask<AsyncFn, AsyncFnResult>[] = [];
  private currentPendingTasks: number = 0;
  private readonly maxConcurrentTasks: number = 1;
  private readonly retryDeps: CdfRetryDeps;

  public constructor(
    maxConcurrentTasks: number = DEFAULT_MAX_CONCURRENT_TASKS,
    retryDeps: CdfRetryDeps = {},
  ) {
    this.maxConcurrentTasks = maxConcurrentTasks;
    this.retryDeps = retryDeps;
  }

  public schedule(fn: AsyncFn, options: { key?: string } = {}): Promise<AsyncFnResult> {
    this.startTrackingTime();

    return new Promise((resolve, reject) => {
      if (options.key !== undefined) {
        this.pendingTasks
          .filter((task) => task.key === options.key)
          .forEach((task) => {
            task.reject(new AbortError());
          });
        this.pendingTasks = this.pendingTasks.filter((task) => task.key !== options.key);
      }

      this.pendingTasks.push({ resolve, reject, fn, key: options.key });
      this.attemptConsumingNextTask();
    });
  }

  public async attemptConsumingNextTask(): Promise<void> {
    if (this.pendingTasks.length === 0) return;
    if (this.currentPendingTasks >= this.maxConcurrentTasks) return;

    const pendingTask = this.pendingTasks.shift();
    if (pendingTask === undefined) {
      throw new Error('pendingTask is undefined, this should never happen');
    }

    this.currentPendingTasks++;
    const { fn, resolve, reject } = pendingTask;

    try {
      const result = await executeWithCdfRetry(fn, this.retryDeps);
      resolve(result);
    } catch (e) {
      reject(e);
    } finally {
      this.currentPendingTasks--;
      this.tick();
      this.attemptConsumingNextTask();
    }
  }

  public clearQueue = (): void => {
    this.pendingTasks = [];
  };

  private startTime: number | null = null;

  private startTrackingTime = (): void => {
    if (this.startTime === null) {
      this.startTime = performance.now();
    }
  };

  private tick = (): void => {
    if (this.pendingTasks.length === 0) {
      this.startTime = null;
    }
  };
}

export const cdfTaskRunner = new QueuedTaskRunner(DEFAULT_MAX_CONCURRENT_TASKS);
