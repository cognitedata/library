import { HttpError } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

import type * as CanvasUser from "./canvas-user";

afterEach(() => {
	vi.restoreAllMocks();
});

describe("resolveCanvasUserId", () => {
	let resolveCanvasUserId: typeof CanvasUser.resolveCanvasUserId;

	beforeEach(async () => {
		vi.resetModules();
		({ resolveCanvasUserId } = await import("./canvas-user"));
	});
	it("prefers userIdentifier over email from profiles.me", async () => {
		const client = createMockCogniteClient({
			profiles: {
				me: vi.fn().mockResolvedValue({
					email: "user@example.com",
					displayName: "User Name",
					userIdentifier: "id-1",
				}),
			},
		});

		await expect(resolveCanvasUserId(client)).resolves.toBe("id-1");
	});

	it("falls back to displayName when userIdentifier is missing", async () => {
		const client = createMockCogniteClient({
			profiles: {
				me: vi.fn().mockResolvedValue({
					email: null,
					displayName: "Service Bot",
					userIdentifier: "",
				}),
			},
		});

		await expect(resolveCanvasUserId(client)).resolves.toBe("Service Bot");
	});

	it("falls back to email when userIdentifier and displayName are missing", async () => {
		const client = createMockCogniteClient({
			profiles: {
				me: vi.fn().mockResolvedValue({
					email: "svc@example.com",
					displayName: "",
					userIdentifier: "",
				}),
			},
		});

		await expect(resolveCanvasUserId(client)).resolves.toBe("svc@example.com");
	});

	it("calls profiles.me only once when resolved repeatedly", async () => {
		const me = vi.fn().mockResolvedValue({
			email: "user@example.com",
			userIdentifier: "id-1",
		});
		const client = createMockCogniteClient({ profiles: { me } });

		await expect(resolveCanvasUserId(client)).resolves.toBe("id-1");
		await expect(resolveCanvasUserId(client)).resolves.toBe("id-1");

		expect(me).toHaveBeenCalledTimes(1);
	});

	it("falls back to root-cause-analysis when profile call fails", async () => {
		const client = createMockCogniteClient({
			profiles: {
				me: vi.fn().mockRejectedValue(new Error("Forbidden")),
			},
		});

		await expect(resolveCanvasUserId(client)).resolves.toBe(
			"root-cause-analysis"
		);
	});

	it("schedules profiles.me through cdfTaskRunner and retries 429 responses", async () => {
		const { cdfTaskRunner } = await import("@/shared/utils/semaphore");
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const me = vi
			.fn()
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValueOnce({
				email: "user@example.com",
				userIdentifier: "id-after-retry",
			});
		const client = createMockCogniteClient({ profiles: { me } });

		await expect(resolveCanvasUserId(client)).resolves.toBe("id-after-retry");
		expect(scheduleSpy).toHaveBeenCalled();
		expect(me).toHaveBeenCalledTimes(2);
	});
});
