import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { SummaryInstance } from "@/types/operations";
import { PodcastTab, PodcastTabContext } from "./PodcastTab";

const summary: SummaryInstance = {
	externalId: "ops_summary_2026-01-01_2026-01-07_abc",
	space: "ops_summaries",
	createdTime: Date.now(),
	properties: {},
};

describe(PodcastTab.name, () => {
	it("renders empty state with generate button", () => {
		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: null,
						isLoading: false,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: null,
						result: null,
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		expect(screen.getByText(/No podcast yet/i)).toBeTruthy();
		expect(
			screen.getByRole("button", { name: /Generate podcast/i })
		).toBeTruthy();
	});

	it("renders loading state while checking for an existing podcast", () => {
		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: undefined,
						isLoading: true,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: null,
						result: null,
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		expect(screen.getByText(/Checking for an existing podcast/i)).toBeTruthy();
	});

	it("renders player and transcript when a podcast exists", () => {
		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: {
							script: "Hello from the podcast",
							audioUrl: "https://dl.example/audio.mp3",
							scriptExternalId: "x_podcast_script",
							audioExternalId: "x_podcast_audio",
						},
						isLoading: false,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: true,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: null,
						result: null,
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		expect(screen.getByText("Transcript")).toBeTruthy();
		expect(screen.getByText(/Hello from the podcast/i)).toBeTruthy();
		expect(document.querySelector("audio")).toBeTruthy();
		expect(
			screen.getByRole("button", { name: /Regenerate podcast/i })
		).toBeTruthy();
	});

	it("renders error state", () => {
		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: null,
						isLoading: false,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: "Generation failed",
						result: null,
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		expect(screen.getByText("Generation failed")).toBeTruthy();
	});

	it("calls generate when the button is clicked", () => {
		const generate = vi.fn().mockResolvedValue({ success: true });
		const clearError = vi.fn();

		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: null,
						isLoading: false,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate,
						isGenerating: false,
						error: null,
						result: null,
						clearError,
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		fireEvent.click(screen.getByRole("button", { name: /Generate podcast/i }));
		expect(clearError).toHaveBeenCalled();
		expect(generate).toHaveBeenCalledWith(summary);
	});

	it("surfaces re-query failure on Retry load with throwOnError", async () => {
		const refetch = vi.fn().mockRejectedValue(new Error("Retry network error"));

		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: null,
						isLoading: false,
						isError: true,
						error: new Error("Initial load failed"),
						refetch,
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: null,
						result: null,
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		fireEvent.click(screen.getByRole("button", { name: /Retry load/i }));
		expect(refetch).toHaveBeenCalledWith({ throwOnError: true });
		expect(await screen.findByText("Retry network error")).toBeTruthy();
	});

	it("shows partial script alongside error when generation partially succeeded", () => {
		render(
			<PodcastTabContext.Provider
				value={{
					useSavedPodcast: () => ({
						podcast: null,
						isLoading: false,
						isError: false,
						error: null,
						refetch: vi.fn(),
						hasPodcast: false,
					}),
					usePodcastGeneration: () => ({
						generate: vi.fn(),
						isGenerating: false,
						error: "TTS failed",
						result: {
							success: false,
							script: "Partial generated script",
							audio_error: "TTS failed",
						},
						clearError: vi.fn(),
					}),
				}}
			>
				<PodcastTab summary={summary} />
			</PodcastTabContext.Provider>
		);

		expect(screen.getByText("TTS failed")).toBeTruthy();
		expect(screen.getByText("Transcript")).toBeTruthy();
		expect(screen.getByText(/Partial generated script/i)).toBeTruthy();
	});
});
