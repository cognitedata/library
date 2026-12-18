import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { RcaAnalysisLoadingState } from "./RcaAnalysisLoadingState";

describe(RcaAnalysisLoadingState.name, () => {
	it("shows cached loading message when showCachedRcaLoading is true", () => {
		render(
			<RcaAnalysisLoadingState
				showCachedRcaLoading={true}
				progressMessage="Building cause map…"
			/>
		);

		expect(screen.getByText("Loading saved RCA…")).toBeInTheDocument();
		expect(screen.queryByText("Building cause map…")).not.toBeInTheDocument();
	});

	it("shows progressMessage and hides cached text when showCachedRcaLoading is false", () => {
		render(
			<RcaAnalysisLoadingState
				showCachedRcaLoading={false}
				progressMessage="Evaluating root causes…"
			/>
		);

		expect(screen.getByText("Evaluating root causes…")).toBeInTheDocument();
		expect(screen.queryByText("Loading saved RCA…")).not.toBeInTheDocument();
	});

	it("falls back to default loader message when progressMessage is null", () => {
		render(
			<RcaAnalysisLoadingState
				showCachedRcaLoading={false}
				progressMessage={null}
			/>
		);

		expect(screen.getByText("Analyzing failure modes…")).toBeInTheDocument();
		expect(screen.queryByText("Loading saved RCA…")).not.toBeInTheDocument();
	});
});
