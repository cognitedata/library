import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { SplitCacheButton } from "@/components/investigation/SplitCacheButton";

describe(SplitCacheButton.name, () => {
	it("renders disabled checking state while checking for saved data", () => {
		render(
			<SplitCacheButton
				isCheckingStore
				showCachedMenu={false}
				freshLabel="Start data retrieval"
				cachedLabel="Continue to data retrieval"
				menuAriaLabel="Data retrieval options"
				rerunLabel="Run fresh data retrieval"
				onRunFresh={vi.fn()}
				onUseCached={vi.fn()}
			/>
		);

		const button = screen.getByRole("button", {
			name: /checking for saved data/i,
		});
		expect(button).toBeDisabled();
	});

	it("invokes onRunFresh on primary click when no cached menu is shown", async () => {
		const onRunFresh = vi.fn();
		render(
			<SplitCacheButton
				isCheckingStore={false}
				showCachedMenu={false}
				freshLabel="Start data retrieval"
				cachedLabel="Continue to data retrieval"
				menuAriaLabel="Data retrieval options"
				rerunLabel="Run fresh data retrieval"
				onRunFresh={onRunFresh}
				onUseCached={vi.fn()}
			/>
		);

		await userEvent.click(
			screen.getByRole("button", { name: /start data retrieval/i })
		);
		expect(onRunFresh).toHaveBeenCalledOnce();
	});

	it("invokes onUseCached on primary click and onRunFresh from dropdown menu when cached", async () => {
		const onRunFresh = vi.fn();
		const onUseCached = vi.fn();
		render(
			<SplitCacheButton
				isCheckingStore={false}
				showCachedMenu
				freshLabel="Start data retrieval"
				cachedLabel="Continue to data retrieval"
				menuAriaLabel="Data retrieval options"
				rerunLabel="Run fresh data retrieval"
				cacheAgeLabel="5m ago"
				onRunFresh={onRunFresh}
				onUseCached={onUseCached}
			/>
		);

		await userEvent.click(
			screen.getByRole("button", { name: /continue to data retrieval/i })
		);
		expect(onUseCached).toHaveBeenCalledOnce();

		await userEvent.click(
			screen.getByRole("button", { name: "Data retrieval options" })
		);
		await userEvent.click(
			screen.getByRole("menuitem", { name: /run fresh data retrieval/i })
		);
		expect(onRunFresh).toHaveBeenCalledOnce();
	});
});
