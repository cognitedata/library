import type { CogniteClient } from "@cognite/sdk";

export type MockCogniteClientShape = {
	project: string;
	authenticate?: () => Promise<string | undefined>;
	getBaseUrl?: () => string;
	getDefaultRequestHeaders?: () => Record<string, string>;
	get?: CogniteClient["get"];
	post?: CogniteClient["post"];
	files?: { retrieve: (ids: object[]) => Promise<object[]> };
	instances?: Partial<
		Record<
			"retrieve" | "list" | "search" | "query" | "upsert" | "delete",
			(...args: never[]) => unknown
		>
	>;
	profiles?: Partial<Pick<CogniteClient["profiles"], "me">>;
	timeseries?: Partial<Record<"retrieve", (...args: never[]) => unknown>>;
	datapoints?: Partial<
		Record<"retrieve" | "retrieveLatest", (...args: never[]) => unknown>
	>;
};

const defaultMockCogniteClient: MockCogniteClientShape = {
	project: "test-project",
	authenticate: async () => "test-token",
	getBaseUrl: () => "https://api.cognitedata.com",
	getDefaultRequestHeaders: () => ({ Authorization: "Bearer test-token" }),
};

export function createMockCogniteClient(
	overrides: Partial<MockCogniteClientShape> = {}
): CogniteClient {
	return { ...defaultMockCogniteClient, ...overrides } as CogniteClient;
}
