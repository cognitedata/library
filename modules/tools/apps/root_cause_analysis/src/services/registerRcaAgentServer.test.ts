import type { createAgentServer, HostAppAPI } from "@cognite/app-sdk";
import { describe, expect, it, vi } from "vitest";

import { getRcaAgentServerUri } from "@/services/rcaAgentConstants";
import {
	registerRcaAgentServer,
	unregisterRcaAgentServer,
} from "@/services/registerRcaAgentServer";
import { createMockHostAppApi } from "@/test/createMockHostAppApi";

describe(registerRcaAgentServer.name, () => {
	it("registers the RCA agent server with resources", async () => {
		const registerServer = vi.fn(async () => undefined);
		const mockServer: ReturnType<typeof createAgentServer> = {
			uri: getRcaAgentServerUri(),
			actions: new Map(),
			resources: new Map(),
		};
		const createServer = vi.fn(() => mockServer);
		const buildResources = vi.fn(() => []);
		const api = {} as HostAppAPI;

		await registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources,
		});

		expect(createServer).toHaveBeenCalledWith({
			uri: getRcaAgentServerUri(),
			actions: [],
			resources: [],
		});
		expect(registerServer).toHaveBeenCalledWith(api, mockServer);
	});

	it("reuses an in-flight registration for the same host API", async () => {
		let resolveRegister: (() => void) | undefined;
		const registerServer = vi.fn(
			() =>
				new Promise<void>((resolve) => {
					resolveRegister = resolve;
				})
		);
		const createServer = vi.fn(() => ({
			uri: getRcaAgentServerUri(),
			actions: new Map(),
			resources: new Map(),
		}));
		const api = {} as HostAppAPI;

		const first = registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources: () => [],
		});
		const second = registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources: () => [],
		});

		expect(createServer).toHaveBeenCalledTimes(1);
		expect(registerServer).toHaveBeenCalledTimes(1);

		resolveRegister?.();
		await Promise.all([first, second]);
	});

	it("clears failed registrations so a later call can retry", async () => {
		const registerServer = vi
			.fn()
			.mockRejectedValueOnce(new Error("register failed"))
			.mockResolvedValueOnce(undefined);
		const createServer = vi.fn(() => ({
			uri: getRcaAgentServerUri(),
			actions: new Map(),
			resources: new Map(),
		}));
		const api = {} as HostAppAPI;

		await expect(
			registerRcaAgentServer(api, {
				createServer,
				registerServer,
				buildResources: () => [],
			})
		).rejects.toThrow("register failed");

		await registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources: () => [],
		});

		expect(registerServer).toHaveBeenCalledTimes(2);
	});

	it("unregisters the agent server and allows a later registration", async () => {
		const registerServer = vi.fn(async () => undefined);
		const unregisterAgentServer = vi.fn(async () => undefined);
		const createServer = vi.fn(() => ({
			uri: getRcaAgentServerUri(),
			actions: new Map(),
			resources: new Map(),
		}));
		const api = createMockHostAppApi({ unregisterAgentServer });

		await registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources: () => [],
		});

		await unregisterRcaAgentServer(api);

		expect(unregisterAgentServer).toHaveBeenCalledWith(getRcaAgentServerUri());

		await registerRcaAgentServer(api, {
			createServer,
			registerServer,
			buildResources: () => [],
		});

		expect(createServer).toHaveBeenCalledTimes(2);
	});

	it("no-ops unregister when the agent server was never registered", async () => {
		const unregisterAgentServer = vi.fn(async () => undefined);
		const api = createMockHostAppApi({ unregisterAgentServer });

		await unregisterRcaAgentServer(api);

		expect(unregisterAgentServer).not.toHaveBeenCalled();
	});
});
