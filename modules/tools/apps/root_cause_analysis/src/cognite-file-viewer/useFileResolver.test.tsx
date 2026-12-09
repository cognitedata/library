import { renderHook, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { resolveFileDownloadConfig } from "./fileResolution";
import type { FileSource } from "./types";
import { useFileResolver } from "./useFileResolver";

// Module-level service boundary; isolates hook unit test from CDF file fetching
vi.mock("./fileResolution", () => ({
	resolveFileDownloadConfig: vi.fn(),
}));

const mockResolve = vi.mocked(resolveFileDownloadConfig);

function createClient() {
	const retrieve = vi.fn(async (_ids: object[]) => [
		{ id: 1, name: "file.pdf" },
	]);
	return { retrieve, client: createMockCogniteClient({ files: { retrieve } }) };
}

describe(useFileResolver.name, () => {
	beforeEach(() => {
		mockResolve.mockReset();
		mockResolve.mockResolvedValue({
			url: "https://files.test/a",
			mimeType: "application/pdf",
		});
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("schedules files.retrieve through cdfTaskRunner", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const retrieve = vi.fn().mockResolvedValueOnce([
			{
				id: 42,
				name: "report.pdf",
				mimeType: "application/pdf",
			},
		]);
		mockResolve.mockResolvedValueOnce({
			url: "https://files.example.test/report.pdf",
			mimeType: "application/pdf",
		});
		const client = createMockCogniteClient({ files: { retrieve } });

		const { result } = renderHook(() =>
			useFileResolver({ space: "cdf_cdm", externalId: "report-42" }, client)
		);

		await waitFor(() => {
			expect(result.current.isLoading).toBe(false);
		});

		expect(scheduleSpy).toHaveBeenCalled();
		expect(retrieve).toHaveBeenCalledTimes(1);
		expect(result.current.error).toBeNull();
		expect(result.current.url).toBe("https://files.example.test/report.pdf");
	});

	it("resolves a source once, even when the caller passes a new but equal source object each render", async () => {
		const { retrieve, client } = createClient();
		const { result, rerender } = renderHook(
			({ source }: { source: FileSource }) => useFileResolver(source, client),
			{ initialProps: { source: { space: "cdf_cdm", externalId: "file-1" } } }
		);
		await waitFor(() => expect(result.current.isLoading).toBe(false));

		rerender({ source: { space: "cdf_cdm", externalId: "file-1" } });
		rerender({ source: { space: "cdf_cdm", externalId: "file-1" } });

		expect(retrieve).toHaveBeenCalledTimes(1);
	});

	it("resolves again when the source actually changes", async () => {
		const { retrieve, client } = createClient();
		const { result, rerender } = renderHook(
			({ source }: { source: FileSource }) => useFileResolver(source, client),
			{ initialProps: { source: { space: "cdf_cdm", externalId: "file-1" } } }
		);
		await waitFor(() => expect(result.current.isLoading).toBe(false));

		rerender({ source: { space: "cdf_cdm", externalId: "file-2" } });
		await waitFor(() => expect(retrieve).toHaveBeenCalledTimes(2));

		expect(retrieve).toHaveBeenLastCalledWith([
			{ instanceId: { space: "cdf_cdm", externalId: "file-2" } },
		]);
	});

	it("reports an error when a CDF source has no client", async () => {
		const { result } = renderHook(() =>
			useFileResolver({ space: "cdf_cdm", externalId: "file-1" })
		);

		await waitFor(() => expect(result.current.error).toBeInstanceOf(Error));

		expect(result.current.error?.message).toMatch(/CogniteClient is required/);
	});
});
