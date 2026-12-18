import { describe, expect, it } from "vitest";

import { getRcaDraftResourceUri } from "@/services/rcaAgentConstants";
import { buildRcaAgentResources } from "./rcaAgentResources";

describe(buildRcaAgentResources.name, () => {
	it("exposes the RCA draft resource with the expected URI", () => {
		const [resource] = buildRcaAgentResources();
		expect(resource.uri).toBe(getRcaDraftResourceUri());
	});

	it("returns wrapped RCA text when context is available", async () => {
		const [resource] = buildRcaAgentResources({
			getContext: () => ({ sessionKey: "session-1", rcaText: "# Summary" }),
			buildResourceText: (rcaText) => `wrapped:${rcaText}`,
		});

		const result = await resource.read();

		expect(result).toEqual([{ type: "text", text: "wrapped:# Summary" }]);
	});

	it("returns a fallback message when no RCA context is available", async () => {
		const [resource] = buildRcaAgentResources({
			getContext: () => null,
			buildResourceText: () => "unused",
		});

		const result = await resource.read();

		expect(result).toEqual([
			{ type: "text", text: "No RCA draft is currently available in the app." },
		]);
	});
});
