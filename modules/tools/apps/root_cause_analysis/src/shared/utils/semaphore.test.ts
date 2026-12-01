import { CogniteError, HttpError } from '@cognite/sdk';
import { afterEach, describe, expect, it, vi } from 'vitest';

import QueuedTaskRunner, {
  AbortError,
  calculateExponentialJitterDelayMs,
  executeWithCdfRetry,
  getRetryAfterDelayMs,
  isCdfRateLimitError,
} from './semaphore';

afterEach(() => {
  vi.restoreAllMocks();
});

describe(AbortError.name, () => {
  it('sets the error name', () => {
    expect(new AbortError('cancelled').name).toBe('AbortError');
  });
});

describe(isCdfRateLimitError.name, () => {
  it('detects CogniteError and HttpError 429 responses', () => {
    expect(isCdfRateLimitError(new CogniteError('Too many requests', 429))).toBe(true);
    expect(
      isCdfRateLimitError(
        new HttpError(429, { error: { code: 429, message: 'Too many requests' } }, {}),
      ),
    ).toBe(true);
  });

  it('returns false for other errors', () => {
    expect(isCdfRateLimitError(new CogniteError('Forbidden', 403))).toBe(false);
    expect(isCdfRateLimitError(new Error('network down'))).toBe(false);
  });
});

describe(calculateExponentialJitterDelayMs.name, () => {
  it('applies full jitter within the exponential cap', () => {
    expect(
      calculateExponentialJitterDelayMs(2, {
        baseDelayMs: 100,
        maxDelayMs: 1_000,
        random: () => 0.5,
      }),
    ).toBe(200);
  });

  it('caps delay at maxDelayMs', () => {
    expect(
      calculateExponentialJitterDelayMs(10, {
        baseDelayMs: 250,
        maxDelayMs: 500,
        random: () => 1,
      }),
    ).toBe(500);
  });
});

describe(getRetryAfterDelayMs.name, () => {
  it('parses Retry-After seconds from HttpError headers', () => {
    const error = new HttpError(
      429,
      { error: { code: 429, message: 'Too many requests' } },
      { 'retry-after': '2' },
    );

    expect(getRetryAfterDelayMs(error)).toBe(2_000);
  });
});

describe(executeWithCdfRetry.name, () => {
  it('returns immediately when the task succeeds', async () => {
    const fn = vi.fn(async () => 'ok');
    const sleep = vi.fn(async () => {});

    await expect(executeWithCdfRetry(fn, { sleep })).resolves.toBe('ok');

    expect(fn).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('retries on 429 with jittered backoff before succeeding', async () => {
    const fn = vi
      .fn()
      .mockRejectedValueOnce(new CogniteError('Too many requests', 429))
      .mockRejectedValueOnce(new CogniteError('Too many requests', 429))
      .mockResolvedValue('ok');
    const sleep = vi.fn(async () => {});

    await expect(
      executeWithCdfRetry(fn, {
        sleep,
        random: () => 0.5,
        baseDelayMs: 100,
      }),
    ).resolves.toBe('ok');

    expect(fn).toHaveBeenCalledTimes(3);
    expect(sleep).toHaveBeenCalledTimes(2);
    expect(sleep).toHaveBeenNthCalledWith(1, 50);
    expect(sleep).toHaveBeenNthCalledWith(2, 100);
  });

  it('prefers Retry-After over jitter when provided', async () => {
    const fn = vi
      .fn()
      .mockRejectedValueOnce(
        new HttpError(
          429,
          { error: { code: 429, message: 'Too many requests' } },
          { 'retry-after': '3' },
        ),
      )
      .mockResolvedValue('ok');
    const sleep = vi.fn(async () => {});

    await expect(executeWithCdfRetry(fn, { sleep })).resolves.toBe('ok');

    expect(sleep).toHaveBeenCalledWith(3_000);
  });

  it('rethrows non-429 errors without retrying', async () => {
    const fn = vi.fn(async () => {
      throw new CogniteError('Forbidden', 403);
    });
    const sleep = vi.fn(async () => {});

    await expect(executeWithCdfRetry(fn, { sleep })).rejects.toThrow('Forbidden');

    expect(fn).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
  });

  it('stops after maxRetries and rethrows the last 429', async () => {
    const rateLimitError = new CogniteError('Too many requests', 429);
    const fn = vi.fn(async () => {
      throw rateLimitError;
    });
    const sleep = vi.fn(async () => {});

    await expect(
      executeWithCdfRetry(fn, {
        maxRetries: 2,
        sleep,
        random: () => 0,
        baseDelayMs: 50,
      }),
    ).rejects.toBe(rateLimitError);

    expect(fn).toHaveBeenCalledTimes(3);
    expect(sleep).toHaveBeenCalledTimes(2);
  });
});

describe(QueuedTaskRunner.name, () => {
  it('runs scheduled tasks and returns results', async () => {
    const runner = new QueuedTaskRunner(2);

    await expect(runner.schedule(async () => 1)).resolves.toBe(1);
    await expect(runner.schedule(async () => 2)).resolves.toBe(2);
  });

  it('rejects pending tasks that share the same key', async () => {
    const runner = new QueuedTaskRunner(1);
    const gate = createGate();

    const blocker = runner.schedule(() => gate.promise);
    const firstKeyed = runner.schedule(async () => 'first', { key: 'details' });
    const secondKeyed = runner.schedule(async () => 'second', { key: 'details' });

    await expect(firstKeyed).rejects.toBeInstanceOf(AbortError);
    gate.resolve();
    await expect(blocker).resolves.toBeUndefined();
    await expect(secondKeyed).resolves.toBe('second');
  });

  it('propagates task failures to the caller', async () => {
    const runner = new QueuedTaskRunner(1);

    await expect(
      runner.schedule(async () => {
        throw new Error('cdf failed');
      }),
    ).rejects.toThrow('cdf failed');
  });

  it('retries rate-limited tasks before succeeding', async () => {
    let attempts = 0;
    const sleep = vi.fn(async () => {});
    const runner = new QueuedTaskRunner(1, { sleep, random: () => 0, baseDelayMs: 25 });

    await expect(
      runner.schedule(async () => {
        attempts += 1;
        if (attempts < 3) {
          throw new CogniteError('Too many requests', 429);
        }
        return 'recovered';
      }),
    ).resolves.toBe('recovered');

    expect(attempts).toBe(3);
    expect(sleep).toHaveBeenCalledTimes(2);
  });
});

function createGate(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = () => res();
  });
  return { promise, resolve };
}
