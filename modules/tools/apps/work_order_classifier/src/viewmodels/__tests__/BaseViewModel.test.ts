import { describe, expect, it, vi } from "vitest";
import { BaseViewModel } from "../BaseViewModel";

class TestViewModel extends BaseViewModel<{ count: number; label: string }> {
	constructor() {
		super({ count: 0, label: "initial" });
	}

	increment() {
		this.setState((prev) => ({ count: prev.count + 1 }));
	}

	setLabel(label: string) {
		this.setState({ label });
	}
}

describe("BaseViewModel", () => {
	it("returns initial state via getSnapshot", () => {
		const vm = new TestViewModel();
		expect(vm.getSnapshot()).toEqual({ count: 0, label: "initial" });
	});

	it("updates state and returns new snapshot reference", () => {
		const vm = new TestViewModel();
		const before = vm.getSnapshot();

		vm.increment();

		const after = vm.getSnapshot();
		expect(after.count).toBe(1);
		expect(after).not.toBe(before);
	});

	it("merges partial state, preserving unmodified fields", () => {
		const vm = new TestViewModel();

		vm.setLabel("changed");

		expect(vm.getSnapshot()).toEqual({ count: 0, label: "changed" });
	});

	it("notifies listeners on setState", () => {
		const vm = new TestViewModel();
		const listener = vi.fn();

		vm.subscribe(listener);
		vm.increment();

		expect(listener).toHaveBeenCalledOnce();
	});

	it("unsubscribe stops notifications", () => {
		const vm = new TestViewModel();
		const listener = vi.fn();

		const unsubscribe = vm.subscribe(listener);
		unsubscribe();
		vm.increment();

		expect(listener).not.toHaveBeenCalled();
	});

	it("supports multiple listeners", () => {
		const vm = new TestViewModel();
		const listener1 = vi.fn();
		const listener2 = vi.fn();

		vm.subscribe(listener1);
		vm.subscribe(listener2);
		vm.increment();

		expect(listener1).toHaveBeenCalledOnce();
		expect(listener2).toHaveBeenCalledOnce();
	});

	it("dispose clears all listeners", () => {
		const vm = new TestViewModel();
		const listener = vi.fn();

		vm.subscribe(listener);
		vm.dispose();
		vm.increment();

		expect(listener).not.toHaveBeenCalled();
	});

	it("setState with function updater reads current state", () => {
		const vm = new TestViewModel();

		vm.increment();
		vm.increment();
		vm.increment();

		expect(vm.getSnapshot().count).toBe(3);
	});
});
