import type { HostAppAPI } from "@cognite/app-sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { clearPaiaSeededInvestigations } from "@/services/rcaPaiaSession";
import { createMockHostAppApi } from "@/test/createMockHostAppApi";
import { openAskAtlasPaia } from "./openAskAtlasPaia";

function createTestHostAppApi(): HostAppAPI {
	return createMockHostAppApi({
		sendAgentLayoutMode: vi.fn(async () => undefined),
		sendAgentMessage: vi.fn(async () => undefined),
	});
}

function createTestDeps(
	overrides: Partial<Parameters<typeof openAskAtlasPaia>[2]> = {}
): NonNullable<Parameters<typeof openAskAtlasPaia>[2]> {
	return {
		getRcaAnalysisAgentId: () => "agent_rca_analysis",
		isSeeded: () => false,
		markSeeded: vi.fn(),
		buildVisibleSeedMessage: vi.fn(() => "visible-seed"),
		syncResourceContext: vi.fn(),
		ensureAgentServerRegistered: vi.fn(async () => undefined),
		...overrides,
	};
}

describe(openAskAtlasPaia.name, () => {
	afterEach(() => {
		clearPaiaSeededInvestigations();
	});

	it("opens PAIA and seeds a new session on first Ask Atlas for an investigation", async () => {
		const api = createTestHostAppApi();
		const buildVisibleSeedMessage = vi.fn(() => "visible-seed");
		const syncResourceContext = vi.fn();
		const ensureAgentServerRegistered = vi.fn(async () => undefined);

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-1", rcaText: "# RCA draft" },
			{
				...createTestDeps(),
				buildVisibleSeedMessage,
				syncResourceContext,
				ensureAgentServerRegistered,
			}
		);

		expect(syncResourceContext).toHaveBeenCalledWith({
			sessionKey: "session-1",
			rcaText: "# RCA draft",
		});
		expect(ensureAgentServerRegistered).toHaveBeenCalledWith(api);
		expect(api.sendAgentLayoutMode).toHaveBeenCalledWith({
			mode: "sidebar",
			agentExternalId: "agent_rca_analysis",
		});
		expect(buildVisibleSeedMessage).toHaveBeenCalled();
		expect(api.sendAgentMessage).toHaveBeenCalledWith({
			message: "visible-seed",
			newSession: true,
		});
	});

	it("reopens the sidebar without re-seeding for the same investigation session", async () => {
		const api = createTestHostAppApi();

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-1", rcaText: "# RCA draft" },
			{
				...createTestDeps({ isSeeded: () => true }),
			}
		);

		expect(api.sendAgentLayoutMode).toHaveBeenCalledWith({
			mode: "sidebar",
			agentExternalId: "agent_rca_analysis",
		});
		expect(api.sendAgentMessage).not.toHaveBeenCalled();
	});

	it("syncs off-screen RCA context even when the investigation is already seeded", async () => {
		const api = createTestHostAppApi();
		const syncResourceContext = vi.fn();

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-1", rcaText: "# Updated RCA" },
			{
				...createTestDeps({ isSeeded: () => true, syncResourceContext }),
			}
		);

		expect(syncResourceContext).toHaveBeenCalledWith({
			sessionKey: "session-1",
			rcaText: "# Updated RCA",
		});
	});

	it("seeds again when a new investigation session key is used", async () => {
		const api = createTestHostAppApi();
		const markSeeded = vi.fn();
		const seeded = new Set<string>();

		const deps = {
			...createTestDeps({
				isSeeded: (sessionKey: string) => seeded.has(sessionKey),
				markSeeded: (sessionKey: string) => {
					seeded.add(sessionKey);
					markSeeded(sessionKey);
				},
				buildVisibleSeedMessage: () => "visible-seed",
			}),
		};

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-a", rcaText: "report-a" },
			deps
		);
		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-b", rcaText: "report-b" },
			deps
		);

		expect(api.sendAgentMessage).toHaveBeenCalledTimes(2);
		expect(markSeeded).toHaveBeenCalledWith("session-a");
		expect(markSeeded).toHaveBeenCalledWith("session-b");
	});

	it("throws when session key or report text is missing", async () => {
		const api = createTestHostAppApi();

		await expect(
			openAskAtlasPaia(api, { sessionKey: "", rcaText: "report" })
		).rejects.toThrow(/session/i);
		await expect(
			openAskAtlasPaia(api, { sessionKey: "session-1", rcaText: "  " })
		).rejects.toThrow(/report/i);
	});

	it("uses default resource context sync when no override is provided", async () => {
		const api = createTestHostAppApi();
		const ensureAgentServerRegistered = vi.fn(async () => undefined);

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-default", rcaText: "# RCA draft" },
			{ ensureAgentServerRegistered }
		);

		expect(ensureAgentServerRegistered).toHaveBeenCalledWith(api);
		expect(api.sendAgentLayoutMode).toHaveBeenCalled();
		expect(api.sendAgentMessage).toHaveBeenCalled();
	});

	it("propagates agent server registration failures before opening PAIA", async () => {
		const api = createTestHostAppApi();

		await expect(
			openAskAtlasPaia(
				api,
				{ sessionKey: "session-1", rcaText: "report" },
				{
					...createTestDeps({
						ensureAgentServerRegistered: vi.fn(async () => {
							throw new Error("registration failed");
						}),
					}),
				}
			)
		).rejects.toThrow("registration failed");

		expect(api.sendAgentLayoutMode).not.toHaveBeenCalled();
	});

	it("propagates host API errors from sendAgentLayoutMode", async () => {
		const api = createTestHostAppApi();
		vi.mocked(api.sendAgentLayoutMode).mockRejectedValueOnce(
			new Error("PAIA unavailable")
		);

		await expect(
			openAskAtlasPaia(
				api,
				{ sessionKey: "session-1", rcaText: "report" },
				createTestDeps({
					isSeeded: () => false,
					buildVisibleSeedMessage: () => "visible-seed",
				})
			)
		).rejects.toThrow("PAIA unavailable");
	});
});

describe("openAskAtlasPaia agent id", () => {
	afterEach(() => {
		clearPaiaSeededInvestigations();
		installAppConfig(createMockAppConfig());
	});

	it("opens PAIA for the RCA analysis agent id in the config", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				agents: { ...base.agents, rcaAnalysisExternalId: "custom_analysis" },
			})
		);
		const api = createTestHostAppApi();
		const { getRcaAnalysisAgentId: _fixed, ...deps } = createTestDeps();

		await openAskAtlasPaia(
			api,
			{ sessionKey: "session-1", rcaText: "report" },
			deps
		);

		expect(api.sendAgentLayoutMode).toHaveBeenCalledWith({
			mode: "sidebar",
			agentExternalId: "custom_analysis",
		});
	});
});
