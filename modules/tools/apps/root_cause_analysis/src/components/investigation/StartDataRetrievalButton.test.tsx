import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import {
	problemDescription,
	selectedAsset,
	sessionKey,
} from "@/__mocks__/investigation";
import { StartDataRetrievalButton } from "@/components/investigation/StartDataRetrievalButton";
import { useNavigation } from "@/hooks/useNavigation";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";

// Provides controllable navigation state for button unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for button unit test
const mockUseNavigation = vi.mocked(useNavigation);
describe(StartDataRetrievalButton.name, () => {
	it("starts fresh data retrieval when no cache exists", async () => {
		const beginDataRetrieval = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				beginDataRetrieval,
				fetchStoredSession: vi.fn(async () => null),
			})
		);
		render(
			<QueryClientProvider client={createTestQueryClient()}>
				<StartDataRetrievalButton />
			</QueryClientProvider>
		);

		const startButton = await waitFor(() =>
			screen.getByRole("button", { name: /start data retrieval/i })
		);
		await userEvent.click(startButton);
		expect(beginDataRetrieval).toHaveBeenCalledWith("run-fresh");
	});
});
