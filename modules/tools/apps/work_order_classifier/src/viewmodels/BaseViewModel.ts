/**
 * Base view model with subscription support for useSyncExternalStore.
 * Subclasses manage state via setState() and expose it via getSnapshot().
 */

type Listener = () => void;

export class BaseViewModel<TState extends object> {
	private listeners = new Set<Listener>();
	private snapshot: TState;

	constructor(initialState: TState) {
		this.snapshot = initialState;
	}

	getSnapshot = (): TState => this.snapshot;

	subscribe = (listener: Listener): (() => void) => {
		this.listeners.add(listener);
		return () => this.listeners.delete(listener);
	};

	protected setState(
		updater: Partial<TState> | ((prev: TState) => Partial<TState>)
	): void {
		const partial =
			typeof updater === "function" ? updater(this.snapshot) : updater;
		this.snapshot = { ...this.snapshot, ...partial };
		for (const listener of this.listeners) {
			listener();
		}
	}

	protected getState(): TState {
		return this.snapshot;
	}

	dispose(): void {
		this.listeners.clear();
	}
}
