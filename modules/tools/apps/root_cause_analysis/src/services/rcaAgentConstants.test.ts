import { describe, expect, it } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import {
	getRcaAgentServerUri,
	getRcaDraftResourceUri,
} from "./rcaAgentConstants";

describe("rcaAgentConstants", () => {
	it("reads the agent server uri from the loaded config", () => {
		expect(getRcaAgentServerUri()).toBe("root-cause-analysis");
		expect(getRcaDraftResourceUri()).toBe("root-cause-analysis://rca-draft");
	});

	it("follows an explicit config", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			agents: { ...base.agents, resourceServerUri: "custom-server" },
		});

		expect(getRcaAgentServerUri(config)).toBe("custom-server");
		expect(getRcaDraftResourceUri(config)).toBe("custom-server://rca-draft");
	});
});
