import { expect, test } from "@playwright/test";

test("renders the summaries page with a mocked Fusion host", async ({
	page,
}) => {
	let hostRequests = 0;
	await page.route(
		/\/node_modules\/\.vite\/deps\/@cognite_app-sdk_react\.js(?:\?.*)?$/,
		async (route) => {
			hostRequests += 1;
			await route.fulfill({
				contentType: "application/javascript",
				body: `
				import { DEFAULT_NODE_PROPERTIES } from "/src/__mocks__/defaultNodeProperties.ts";
				const sdk = {
					project: "smoke-test",
					dataModels: {
						list: async () => [{
							externalId: "OpsSummarizerConfig_SOL",
							views: [{ externalId: "OpsSummarizerConfig", version: "v1" }]
						}]
					},
					instances: {
						retrieve: async () => ({
							items: [{ properties: {
								dm_sol_ops_summarizer_app: { "OpsSummarizerConfig/v1": DEFAULT_NODE_PROPERTIES }
							} }]
						}),
						query: async () => ({ items: {}, nextCursor: {} }),
						list: async () => ({ items: [] })
					},
					get: async () => ({ data: { items: [] } })
				};
				export function CogniteSdkProvider({ children }) { return children; }
				export function useCogniteSdk() { return sdk; }
			`,
			});
		}
	);

	await page.goto("/");

	await expect(page.getByRole("heading", { name: "Summaries" })).toBeVisible();
	expect(hostRequests).toBeGreaterThan(0);
});
