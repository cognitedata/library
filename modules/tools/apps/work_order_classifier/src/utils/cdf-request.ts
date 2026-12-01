/**
 * Shared gate for CDF HTTP and SDK calls.
 * Caps in-flight requests and retries HTTP 429 using exponential backoff,
 * jitter, and Retry-After, with a fixed retry bound.
 */

const MAX_CONCURRENCY = 4;
const MAX_RETRIES = 4;
const BASE_DELAY_MS = 500;
const MAX_DELAY_MS = 8_000;

type QueueWaiter = () => void;

class ConcurrencyGate {
	private active = 0;
	private readonly waiters: QueueWaiter[] = [];

	constructor(private readonly limit: number) {}

	async run<T>(task: () => Promise<T>): Promise<T> {
		await this.acquire();
		try {
			return await task();
		} finally {
			this.release();
		}
	}

	private acquire(): Promise<void> {
		if (this.active < this.limit) {
			this.active += 1;
			return Promise.resolve();
		}
		return new Promise((resolve) => {
			this.waiters.push(() => {
				this.active += 1;
				resolve();
			});
		});
	}

	private release(): void {
		this.active -= 1;
		const next = this.waiters.shift();
		if (next) next();
	}

	reset(): void {
		this.active = 0;
		this.waiters.length = 0;
	}
}

const gate = new ConcurrencyGate(MAX_CONCURRENCY);

/** Clears in-flight accounting. Test-only. */
export function resetCdfRequestGate(): void {
	gate.reset();
}

function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => {
		setTimeout(resolve, ms);
	});
}

function parseRetryAfter(value: string | null): number | null {
	if (!value) return null;
	const seconds = Number(value);
	if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
	const at = Date.parse(value);
	if (Number.isNaN(at)) return null;
	return Math.max(0, at - Date.now());
}

function backoffMs(attempt: number, retryAfter: string | null): number {
	const fromHeader = parseRetryAfter(retryAfter);
	if (fromHeader != null) return fromHeader;
	const exponential = Math.min(MAX_DELAY_MS, BASE_DELAY_MS * 2 ** attempt);
	const jitter = Math.random() * BASE_DELAY_MS;
	return exponential + jitter;
}

function headerValue(
	headers: Headers | Record<string, string> | undefined,
	name: string
): string | null {
	if (!headers) return null;
	if (typeof (headers as Headers).get === "function") {
		return (headers as Headers).get(name);
	}
	const record = headers as Record<string, string>;
	return record[name] ?? record["Retry-After"] ?? null;
}

function statusOf(error: unknown): number | undefined {
	if (!error || typeof error !== "object") return undefined;
	const candidate = error as { status?: number; statusCode?: number };
	return candidate.status ?? candidate.statusCode;
}

function retryAfterOf(error: unknown): string | null {
	if (!error || typeof error !== "object") return null;
	const headers = (error as { headers?: Headers | Record<string, string> })
		.headers;
	return headerValue(headers, "retry-after");
}

/**
 * Runs a CDF SDK call under the concurrency cap.
 * Retries when the thrown error reports status 429.
 */
export async function withCdfThrottle<T>(task: () => Promise<T>): Promise<T> {
	return gate.run(async () => {
		let lastError: unknown;
		for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
			try {
				return await task();
			} catch (error) {
				lastError = error;
				if (statusOf(error) !== 429 || attempt === MAX_RETRIES) throw error;
				await sleep(backoffMs(attempt, retryAfterOf(error)));
			}
		}
		throw lastError;
	});
}

/**
 * fetch wrapper for CDF REST calls. Same concurrency cap and 429 policy.
 * Returns the last response when retries are exhausted.
 */
export async function cdfFetch(
	input: RequestInfo | URL,
	init?: RequestInit
): Promise<Response> {
	return gate.run(async () => {
		let response: Response | undefined;
		for (let attempt = 0; attempt <= MAX_RETRIES; attempt += 1) {
			response = await fetch(input, init);
			if (response.status !== 429 || attempt === MAX_RETRIES) return response;
			await sleep(
				backoffMs(attempt, response.headers?.get?.("retry-after") ?? null)
			);
		}
		return response as Response;
	});
}
