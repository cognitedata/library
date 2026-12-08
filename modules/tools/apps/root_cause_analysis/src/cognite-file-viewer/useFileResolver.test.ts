import { HttpError } from "@cognite/sdk";
import { renderHook, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { clearAllFileCache } from "./fileResolution";
import { useFileResolver } from "./useFileResolver";

afterEach(() => {
	clearAllFileCache();
	vi.restoreAllMocks();
});

describe(useFileResolver.name, () => {
	it("schedules files.retrieve through cdfTaskRunner and retries 429 responses", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const retrieve = vi
			.fn()
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValueOnce([
				{
					id: 42,
					name: "report.pdf",
					mimeType: "application/pdf",
				},
			]);
		const post = vi.fn().mockResolvedValue({
			data: {
				items: [{ downloadUrl: "https://files.example.test/report.pdf" }],
			},
		});
		const client = createMockCogniteClient({
			files: { retrieve },
			post,
		});

		const { result } = renderHook(() =>
			useFileResolver({ type: "internalId", id: 42 }, client)
		);

		await waitFor(() => {
			expect(result.current.isLoading).toBe(false);
		});

		expect(scheduleSpy).toHaveBeenCalled();
		expect(retrieve).toHaveBeenCalledTimes(2);
		expect(result.current.error).toBeNull();
		expect(result.current.url).toBe("https://files.example.test/report.pdf");
	});
});
