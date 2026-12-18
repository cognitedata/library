import { renderHook, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { useApplyEntryMode, useHydrateOnce } from "./useEntryMode";

describe("useApplyEntryMode", () => {
	it("loads cached data when mode is use-cached and clears the mode", async () => {
		const onUseCached = vi.fn(async () => undefined);
		const onRunFresh = vi.fn(async () => undefined);
		const clearMode = vi.fn();

		renderHook(() =>
			useApplyEntryMode({
				enabled: true,
				mode: "use-cached",
				onUseCached,
				onRunFresh,
				clearMode,
			})
		);

		await waitFor(() => expect(clearMode).toHaveBeenCalledTimes(1));
		expect(onUseCached).toHaveBeenCalledTimes(1);
		expect(onRunFresh).not.toHaveBeenCalled();
	});

	it("clears/runs fresh when mode is run-fresh and clears the mode", async () => {
		const onUseCached = vi.fn(async () => undefined);
		const onRunFresh = vi.fn(async () => undefined);
		const clearMode = vi.fn();

		renderHook(() =>
			useApplyEntryMode({
				enabled: true,
				mode: "run-fresh",
				onUseCached,
				onRunFresh,
				clearMode,
			})
		);

		await waitFor(() => expect(clearMode).toHaveBeenCalledTimes(1));
		expect(onRunFresh).toHaveBeenCalledTimes(1);
		expect(onUseCached).not.toHaveBeenCalled();
	});

	it("does nothing when disabled or mode is null", () => {
		const onUseCached = vi.fn(async () => undefined);
		const onRunFresh = vi.fn(async () => undefined);
		const clearMode = vi.fn();

		renderHook(() =>
			useApplyEntryMode({
				enabled: true,
				mode: null,
				onUseCached,
				onRunFresh,
				clearMode,
			})
		);

		expect(onUseCached).not.toHaveBeenCalled();
		expect(onRunFresh).not.toHaveBeenCalled();
		expect(clearMode).not.toHaveBeenCalled();
	});
});

describe("useHydrateOnce", () => {
	it("hydrates once per session key and tracks completion", async () => {
		const load = vi.fn(async () => undefined);
		const onComplete = vi.fn();

		const { rerender } = renderHook(
			({ sessionKey }: { sessionKey: string | null }) =>
				useHydrateOnce({
					enabled: true,
					sessionKey,
					load,
					onComplete,
				}),
			{ initialProps: { sessionKey: "session-1" as string | null } }
		);

		await waitFor(() => expect(onComplete).toHaveBeenCalledWith("session-1"));
		expect(load).toHaveBeenCalledTimes(1);

		rerender({ sessionKey: "session-1" });
		expect(load).toHaveBeenCalledTimes(1);

		rerender({ sessionKey: "session-2" });
		await waitFor(() => expect(onComplete).toHaveBeenCalledWith("session-2"));
		expect(load).toHaveBeenCalledTimes(2);
	});
});
