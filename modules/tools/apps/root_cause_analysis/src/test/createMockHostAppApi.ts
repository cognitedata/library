import type { HostAppAPI } from "@cognite/app-sdk";

export function createMockHostAppApi(
	overrides: Partial<HostAppAPI> = {}
): HostAppAPI {
	return { ...overrides } as HostAppAPI;
}
