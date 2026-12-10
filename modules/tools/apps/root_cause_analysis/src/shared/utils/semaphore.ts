export class AbortError extends Error {
	public constructor(message: string = "Aborted") {
		super(message);
		this.name = "AbortError";
	}
}

type PendingTask<AsyncFn, AsyncFnResult> = {
	resolve: (result: AsyncFnResult) => void;
	reject: (error: unknown) => void;
	fn: AsyncFn;
	key?: string;
};

// CDF enforces a maximum of 8 concurrent instance_read requests per project.
// Stay at 6 to leave headroom for parallel fetch phases (details + limits).
// This runner only caps concurrency; 429 responses are retried by the Cognite SDK
// (@cognite/sdk-core, up to 5 attempts, all methods), so do not add a second retry
// layer here (see SPEC.md and the test "does not retry a task that rejects with a 429 error").
const DEFAULT_MAX_CONCURRENT_TASKS = 6;

export default class QueuedTaskRunner<
	AsyncFn extends () => Promise<AsyncFnResult>,
	AsyncFnResult = Awaited<ReturnType<AsyncFn>>,
> {
	private pendingTasks: PendingTask<AsyncFn, AsyncFnResult>[] = [];
	private currentPendingTasks: number = 0;
	private readonly maxConcurrentTasks: number;

	public constructor(
		maxConcurrentTasks: number = DEFAULT_MAX_CONCURRENT_TASKS
	) {
		this.maxConcurrentTasks = maxConcurrentTasks;
	}

	public schedule(
		fn: AsyncFn,
		options: { key?: string } = {}
	): Promise<AsyncFnResult> {
		this.startTrackingTime();

		return new Promise((resolve, reject) => {
			if (options.key !== undefined) {
				this.pendingTasks
					.filter((task) => task.key === options.key)
					.forEach((task) => {
						task.reject(new AbortError());
					});
				this.pendingTasks = this.pendingTasks.filter(
					(task) => task.key !== options.key
				);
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
			throw new Error("pendingTask is undefined, this should never happen");
		}

		this.currentPendingTasks++;
		const { fn, resolve, reject } = pendingTask;

		try {
			const result = await fn();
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
