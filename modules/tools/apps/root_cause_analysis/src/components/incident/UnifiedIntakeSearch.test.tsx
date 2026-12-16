import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { UnifiedIntakeSearch } from "@/components/incident/UnifiedIntakeSearch";

const mockSearch = vi.fn();
const mockUseIntakeEntrySearch = vi.fn();

// Isolates search component unit test from CDF intake search calls
vi.mock("@/hooks/useIntakeEntrySearch", () => ({
	useIntakeEntrySearch: () => mockUseIntakeEntrySearch(),
}));

// Stubs auto-select hook to isolate search input rendering and interaction
vi.mock("@/hooks/useAutoselectSingleSearchResult", () => ({
	useAutoselectSingleSearchResult: vi.fn(),
}));

describe(UnifiedIntakeSearch.name, () => {
	beforeEach(() => {
		mockSearch.mockReset();
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [],
			inputQuery: "EM",
			activeQuery: "",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning: null,
			error: null,
			search: mockSearch,
		});
	});

	it("routes native input events through search for browser autocomplete", () => {
		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		const input = screen.getByRole("textbox") as HTMLInputElement;
		fireEvent.input(input, { target: { value: "EM7850H" } });

		expect(mockSearch).toHaveBeenCalledWith("EM7850H");
	});

	it("renders asset and notification results and calls onSelectResult", async () => {
		const onSelectResult = vi.fn();
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [
				{
					kind: "notification",
					notification: {
						space: "cdf_idm",
						externalId: "notif-1",
						title: "Leak alarm",
						description: "Seal leak",
					},
				},
				{
					kind: "asset",
					asset: {
						space: "cdf_cdm",
						externalId: "pump-1",
						name: "Feed Pump",
						description: "Primary pump",
					},
				},
			],
			inputQuery: "pump",
			activeQuery: "pump",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning: null,
			error: null,
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled onSelectResult={onSelectResult} />);

		expect(
			screen.getByRole("list", { name: "Intake search results" })
		).toBeInTheDocument();
		expect(screen.getByText("Leak alarm")).toBeInTheDocument();
		expect(screen.getByText("Feed Pump")).toBeInTheDocument();

		await userEvent.click(screen.getByRole("button", { name: /feed pump/i }));
		expect(onSelectResult).toHaveBeenCalledWith(
			expect.objectContaining({
				kind: "asset",
				asset: expect.objectContaining({ externalId: "pump-1" }),
			})
		);
	});

	it("filters to assets only when assetOnly is set", () => {
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [
				{
					kind: "notification",
					notification: {
						space: "cdf_idm",
						externalId: "notif-1",
						title: "Leak alarm",
						description: "Seal leak",
					},
				},
				{
					kind: "asset",
					asset: {
						space: "cdf_cdm",
						externalId: "pump-1",
						name: "Feed Pump",
						description: "Primary pump",
					},
				},
			],
			inputQuery: "pump",
			activeQuery: "pump",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning: null,
			error: null,
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled assetOnly onSelectResult={vi.fn()} />);

		expect(screen.getByText("Feed Pump")).toBeInTheDocument();
		expect(screen.queryByText("Leak alarm")).not.toBeInTheDocument();
	});

	it("shows partial search warning and query errors", () => {
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [],
			inputQuery: "pump",
			activeQuery: "pump",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning:
				"Unable to check notifications. Other results are shown below.",
			error: new Error("Search failed"),
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		expect(screen.getByRole("status")).toHaveTextContent(
			/unable to check notifications/i
		);
		expect(screen.getByRole("alert")).toHaveTextContent("Search failed");
	});

	it("focuses the search input when enabled", () => {
		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		expect(screen.getByRole("textbox")).toHaveFocus();
	});

	it("shows empty state when no results match the query", () => {
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [],
			inputQuery: "zz",
			activeQuery: "zz",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning: null,
			error: null,
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		expect(screen.getByText(/no results found for/i)).toBeInTheDocument();
	});

	it("uses minQueryLength from useIntakeEntrySearch instead of literal 2", () => {
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [],
			inputQuery: "abc",
			activeQuery: "abc",
			minQueryLength: 4,
			isSearching: false,
			partialSearchWarning: null,
			error: null,
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		expect(screen.queryByText(/no results found for/i)).not.toBeInTheDocument();
	});

	it("hides 'No results found' when the search errored (F26)", () => {
		mockUseIntakeEntrySearch.mockReturnValue({
			results: [],
			inputQuery: "pump",
			activeQuery: "pump",
			minQueryLength: 2,
			isSearching: false,
			partialSearchWarning: null,
			error: new Error("Search failed"),
			search: mockSearch,
		});

		render(<UnifiedIntakeSearch enabled onSelectResult={vi.fn()} />);

		expect(screen.getByRole("alert")).toHaveTextContent("Search failed");
		expect(screen.queryByText(/no results found for/i)).not.toBeInTheDocument();
	});
});
