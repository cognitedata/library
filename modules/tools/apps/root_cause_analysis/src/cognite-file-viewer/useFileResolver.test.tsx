import { renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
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

	it("returns url sources directly without a client", async () => {
		const { result } = renderHook(() =>
			useFileResolver({
				type: "url",
				url: "https://files.test/image.png",
				mimeType: "image/png",
			})
		);

		await waitFor(() => expect(result.current.isLoading).toBe(false));

		expect(result.current.url).toBe("https://files.test/image.png");
		expect(result.current.mimeType).toBe("image/png");
	});

	it("resolves a source once, even when the caller passes a new but equal source object each render", async () => {
		const { retrieve, client } = createClient();
		const { result, rerender } = renderHook(
			({ source }: { source: FileSource }) => useFileResolver(source, client),
			{ initialProps: { source: { type: "internalId", id: 1 } as FileSource } }
		);
		await waitFor(() => expect(result.current.isLoading).toBe(false));

		rerender({ source: { type: "internalId", id: 1 } });
		rerender({ source: { type: "internalId", id: 1 } });

		expect(retrieve).toHaveBeenCalledTimes(1);
	});

	it("resolves again when the source actually changes", async () => {
		const { retrieve, client } = createClient();
		const { result, rerender } = renderHook(
			({ source }: { source: FileSource }) => useFileResolver(source, client),
			{ initialProps: { source: { type: "internalId", id: 1 } as FileSource } }
		);
		await waitFor(() => expect(result.current.isLoading).toBe(false));

		rerender({ source: { type: "internalId", id: 2 } });
		await waitFor(() => expect(retrieve).toHaveBeenCalledTimes(2));

		expect(retrieve).toHaveBeenLastCalledWith([{ id: 2 }]);
	});

	it("reports an error when a CDF source has no client", async () => {
		const { result } = renderHook(() =>
			useFileResolver({ type: "internalId", id: 1 })
		);

		await waitFor(() => expect(result.current.error).toBeInstanceOf(Error));

		expect(result.current.error?.message).toMatch(/CogniteClient is required/);
	});
});
