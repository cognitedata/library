import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { CauseMapLevel } from "@/stores/causeMapStore";
import {
	AnimatingLevelBody,
	RejectedItemsList,
	SectionEmpty,
	SectionThinkingBlock,
	SimpleChosen,
} from "./CauseMapSectionContent";

// Stubs animated loader child component to isolate section content unit tests
vi.mock("@/components/rca/AgentResolvingLoader", () => ({
	AgentResolvingLoaderCompact: () => (
		<div data-testid="agent-resolving-loader-compact" />
	),
}));

// Stubs animation hook to deterministically test AnimatingLevelBody states
vi.mock("@/hooks/useCauseMapAnimations", () => ({
	useCauseMapLevelAnimation: vi.fn(() => ({
		animatedItems: [],
		done: true,
		isFlashing: () => false,
	})),
}));

function makeLevel(overrides: Partial<CauseMapLevel> = {}): CauseMapLevel {
	return {
		name: "Failure Mode",
		evaluations: [
			{
				key: "e1",
				label: "Overload",
				relevant: true,
				reason: "High load detected",
			},
			{
				key: "e2",
				label: "Corrosion",
				relevant: false,
				reason: "No signs of corrosion",
			},
		],
		selectedKey: "e1",
		...overrides,
	};
}

describe(SimpleChosen.name, () => {
	it("renders evaluation label and reason", () => {
		render(
			<SimpleChosen
				evaluation={{
					key: "e1",
					label: "Overload",
					relevant: true,
					reason: "High load detected",
				}}
			/>
		);

		expect(screen.getByText("Overload")).toBeDefined();
		expect(screen.getByText("High load detected")).toBeDefined();
	});

	it("truncates reasons longer than 220 characters", () => {
		const longReason = "a".repeat(250);
		render(
			<SimpleChosen
				evaluation={{
					key: "e1",
					label: "Overload",
					relevant: true,
					reason: longReason,
				}}
			/>
		);

		expect(screen.getByText(`${"a".repeat(217)}…`)).toBeDefined();
	});
});

describe(RejectedItemsList.name, () => {
	it("renders only rejected evaluations", () => {
		render(<RejectedItemsList level={makeLevel()} />);

		expect(screen.getByText("Corrosion")).toBeDefined();
		expect(screen.getByText("No signs of corrosion")).toBeDefined();
		expect(screen.queryByText("Overload")).toBeNull();
	});

	it("renders nothing when there are no rejected evaluations", () => {
		const level = makeLevel({
			evaluations: [
				{ key: "e1", label: "Overload", relevant: true, reason: "High load" },
			],
		});
		const { container } = render(<RejectedItemsList level={level} />);

		expect(container.firstChild).toBeNull();
	});
});

describe(SectionEmpty.name, () => {
	it("renders the empty dash placeholder", () => {
		render(<SectionEmpty />);

		expect(screen.getByText("—")).toBeDefined();
	});
});

describe(SectionThinkingBlock.name, () => {
	it("renders the compact resolving loader", () => {
		render(<SectionThinkingBlock />);

		expect(screen.getByTestId("agent-resolving-loader-compact")).toBeDefined();
	});
});

describe(AnimatingLevelBody.name, () => {
	it("renders SimpleChosen when animation is done", () => {
		render(<AnimatingLevelBody level={makeLevel()} />);

		expect(screen.getByText("Overload")).toBeDefined();
		expect(screen.getByText("High load detected")).toBeDefined();
	});
});
