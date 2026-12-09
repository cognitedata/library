import { CogniteError } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";

import QueuedTaskRunner, { AbortError } from "./semaphore";

afterEach(() => {
	vi.restoreAllMocks();
});

describe(AbortError.name, () => {
	it("sets the error name", () => {
		expect(new AbortError("cancelled").name).toBe("AbortError");
	});
});

describe(QueuedTaskRunner.name, () => {
	it("runs scheduled tasks and returns results", async () => {
		const runner = new QueuedTaskRunner(2);

		await expect(runner.schedule(async () => 1)).resolves.toBe(1);
		await expect(runner.schedule(async () => 2)).resolves.toBe(2);
	});

	it("rejects pending tasks that share the same key", async () => {
		const runner = new QueuedTaskRunner(1);
		const gate = createGate();

		const blocker = runner.schedule(() => gate.promise);
		const firstKeyed = runner.schedule(async () => "first", { key: "details" });
		const secondKeyed = runner.schedule(async () => "second", {
			key: "details",
		});

		await expect(firstKeyed).rejects.toBeInstanceOf(AbortError);
		gate.resolve();
		await expect(blocker).resolves.toBeUndefined();
		await expect(secondKeyed).resolves.toBe("second");
	});

	it("propagates task failures to the caller", async () => {
		const runner = new QueuedTaskRunner(1);

		await expect(
			runner.schedule(async () => {
				throw new Error("cdf failed");
			})
		).rejects.toThrow("cdf failed");
	});

	it("does not retry a task that rejects with a 429 error and still caps concurrency", async () => {
		const runner = new QueuedTaskRunner(2);
		const gate1 = createGate();
		const gate2 = createGate();
		let active = 0;
		let maxActive = 0;

		const rateLimitError = new CogniteError("Too many requests", 429);
		const failingTask = vi.fn(async () => {
			throw rateLimitError;
		});

		await expect(runner.schedule(failingTask)).rejects.toBe(rateLimitError);
		expect(failingTask).toHaveBeenCalledTimes(1);

		const track = (gate: { promise: Promise<void> }) => async () => {
			active += 1;
			maxActive = Math.max(maxActive, active);
			await gate.promise;
			active -= 1;
		};

		const t1 = runner.schedule(track(gate1));
		const t2 = runner.schedule(track(gate2));
		const t3 = runner.schedule(async () => {
			active += 1;
			maxActive = Math.max(maxActive, active);
			active -= 1;
		});

		await Promise.resolve();
		expect(active).toBe(2);
		expect(maxActive).toBe(2);

		gate1.resolve();
		gate2.resolve();
		await Promise.all([t1, t2, t3]);
		expect(maxActive).toBe(2);
	});
});

function createGate(): { promise: Promise<void>; resolve: () => void } {
	let resolve!: () => void;
	const promise = new Promise<void>((res) => {
		resolve = () => res();
	});
	return { promise, resolve };
}
