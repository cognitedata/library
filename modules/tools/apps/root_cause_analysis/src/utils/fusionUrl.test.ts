import { afterEach, describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";

import {
	generateDmsFileFusionUrl,
	generateDmsInstanceFusionUrl,
	generateFilePreviewUrl,
} from "./fusionUrl";

const FUSION = { subdomain: "test-org", project: "test-project" };

function setLocation(location: {
	hostname: string;
	pathname: string;
	search: string;
}): void {
	vi.stubGlobal("location", location);
}

afterEach(() => {
	vi.unstubAllGlobals();
});

describe("without a Fusion org", () => {
	it("builds no link when the page is not served from Fusion and no org is given", () => {
		expect(generateFilePreviewUrl(12345)).toBeNull();
		expect(generateDmsFileFusionUrl("ext", "sp")).toBeNull();
		expect(
			generateDmsInstanceFusionUrl(
				"ts-001",
				"sp",
				{
					space: "cdf_cdm",
					version: "v1",
					externalId: "CogniteTimeSeries",
					type: "view",
				},
				{ template: "DMSGenericView", hashStyle: "genericView" }
			)
		).toBeNull();
	});

	it("builds no link when only the org is given", () => {
		expect(
			generateFilePreviewUrl(1, undefined, { subdomain: "test-org" })
		).toBeNull();
	});

	it("does not add a cluster parameter when none is known", () => {
		const url = generateFilePreviewUrl(1, undefined, FUSION);
		expect(url).not.toContain("cluster=");
	});
});

describe("inside Fusion", () => {
	it("takes org, project and cluster from the Fusion URL", () => {
		setLocation({
			hostname: "test-org.fusion.cognite.com",
			pathname: "/test-project/apps",
			search: "?cluster=test-cluster.cognitedata.com",
		});

		const url = generateFilePreviewUrl(7);

		expect(url).toContain(
			"https://test-org.fusion.cognite.com/test-project/search/file/7"
		);
		expect(url).toContain("cluster=test-cluster.cognitedata.com");
	});

	it("falls back to document.referrer and ancestorOrigins when running inside an app iframe", () => {
		setLocation({
			hostname: "apps-cdn.cognite.com",
			pathname: "/bundle/index.html",
			search: "",
		});
		vi.spyOn(document, "referrer", "get").mockReturnValue(
			"https://ref-org.fusion.cognite.com/ref-proj/apps?cluster=ref-cluster.cognitedata.com"
		);

		const fromReferrer = generateFilePreviewUrl(7);
		expect(fromReferrer).toContain(
			"https://ref-org.fusion.cognite.com/ref-proj/search/file/7"
		);
		expect(fromReferrer).toContain("cluster=ref-cluster.cognitedata.com");

		vi.spyOn(document, "referrer", "get").mockReturnValue("");
		vi.stubGlobal("location", {
			hostname: "apps-cdn.cognite.com",
			pathname: "/bundle/index.html",
			search: "",
			ancestorOrigins: ["https://ancestor-org.fusion.cognite.com"],
		});

		expect(
			generateFilePreviewUrl(7, undefined, { project: "anc-proj" })
		).toContain(
			"https://ancestor-org.fusion.cognite.com/anc-proj/search/file/7"
		);
	});
});

describe("fusion settings from the config", () => {
	const base = createMockAppConfig();
	const config = createMockAppConfig({
		fusion: {
			hostSuffix: ".my-fusion.example.com",
			searchWorkspace: "my-search-ws",
			canvasWorkspace: "my-canvas-ws",
			fallbackOrganization: "",
		},
	});

	it("recognises the Fusion host from the configured suffix", () => {
		setLocation({
			hostname: "test-org.my-fusion.example.com",
			pathname: "/test-project/apps",
			search: "",
		});

		expect(generateFilePreviewUrl(7, undefined, { config })).toContain(
			"https://test-org.my-fusion.example.com/test-project/search/file/7"
		);
		expect(generateFilePreviewUrl(7, undefined, { config: base })).toBeNull();
	});

	it("uses the configured search workspace", () => {
		expect(
			generateFilePreviewUrl(1, undefined, { ...FUSION, config })
		).toContain("workspace=my-search-ws");
	});

	it("uses the fallback organization only when the page is not on Fusion", () => {
		const withFallback = createMockAppConfig({
			fusion: { ...base.fusion, fallbackOrganization: "acme" },
		});

		expect(
			generateFilePreviewUrl(1, undefined, {
				project: "p",
				config: withFallback,
			})
		).toContain("https://acme.fusion.cognite.com/p/search/file/1");
		expect(
			generateFilePreviewUrl(1, undefined, { project: "p", config: base })
		).toBeNull();
	});
});

describe("generateFilePreviewUrl", () => {
	it("returns a URL containing the fileId", () => {
		const url = generateFilePreviewUrl(12345, undefined, FUSION);
		expect(url).toContain("12345");
	});

	it("includes preview_instance hash fragment", () => {
		const url = generateFilePreviewUrl(12345, undefined, FUSION);
		expect(url).toContain("preview_instance");
		expect(url).toContain("%22id%22%3A12345");
	});

	it("includes searchQuery fragment when fileName provided", () => {
		const url = generateFilePreviewUrl(12345, "report.pdf", FUSION);
		expect(url).toContain("searchQuery");
		expect(url).toContain("report.pdf");
	});

	it("does not include searchQuery fragment when no fileName", () => {
		const url = generateFilePreviewUrl(12345, undefined, FUSION);
		expect(url).not.toContain("searchQuery");
	});

	it("handles string fileId by converting to number in URL", () => {
		const url = generateFilePreviewUrl("99999", undefined, FUSION);
		expect(url).toContain("99999");
	});

	it("uses custom cluster and subdomain from options", () => {
		const url = generateFilePreviewUrl(1, undefined, {
			subdomain: "myorg",
			project: "myproject",
			cluster: "eu-west-1.cognitedata.com",
		});
		expect(url).toContain("myorg.fusion.cognite.com");
		expect(url).toContain("myproject");
		expect(url).toContain("eu-west-1.cognitedata.com");
	});

	it("includes workspace when provided", () => {
		const url = generateFilePreviewUrl(1, undefined, {
			...FUSION,
			workspace: "industrial-tools",
		});
		expect(url).toContain("workspace=industrial-tools");
	});
});

describe("generateDmsFileFusionUrl", () => {
	const file = (
		externalId: string,
		space: string,
		viewSpace?: string
	): string | null =>
		generateDmsFileFusionUrl(
			externalId,
			space,
			viewSpace,
			undefined,
			undefined,
			FUSION
		);

	it("uses industrial-tools workspace for search links", () => {
		expect(file("ext", "sp")).toContain("workspace=industrial-tools");
	});

	it("returns a URL containing the externalId", () => {
		expect(file("file-ext-001", "sp-instance")).toContain("file-ext-001");
	});

	it("includes the instanceSpace in the path", () => {
		expect(file("file-ext-001", "sp-instance")).toContain("sp-instance");
	});

	it("uses default viewSpace when not provided", () => {
		expect(file("ext", "sp")).toContain("cdf_cdm");
	});

	it("uses custom viewSpace when provided", () => {
		expect(file("ext", "sp", "custom-space")).toContain("custom-space");
	});

	it("includes DMSFileView template in preview_instance fragment", () => {
		expect(file("ext", "sp")).toContain("DMSFileView");
	});

	it("includes searchCategory in the fragment", () => {
		expect(file("ext", "sp")).toContain("searchCategory");
	});

	it("uses custom options when provided", () => {
		const url = generateDmsFileFusionUrl(
			"ext",
			"sp",
			undefined,
			undefined,
			undefined,
			{
				subdomain: "testorg",
				project: "testproj",
			}
		);
		expect(url).toContain("testorg.fusion.cognite.com");
		expect(url).toContain("testproj");
	});

	it("uses the file view from options.config when view arguments are omitted", () => {
		const base = createMockAppConfig();
		const customConfig = createMockAppConfig({
			dataModel: {
				views: {
					...base.dataModel.views,
					file: {
						space: "custom_files",
						externalId: "CustomFile",
						version: "v9",
					},
				},
			},
		});

		const url = generateDmsFileFusionUrl(
			"ext",
			"sp",
			undefined,
			undefined,
			undefined,
			{
				...FUSION,
				config: customConfig,
			}
		);
		expect(url).toContain("/search/file/custom_files/v9/CustomFile/sp/ext");
	});
});

describe("generateDmsInstanceFusionUrl", () => {
	it("builds a timeseries DMS search URL", () => {
		const url = generateDmsInstanceFusionUrl(
			"ts-001",
			"cdf_cdm",
			{
				space: "cdf_cdm",
				version: "v1",
				externalId: "CogniteTimeSeries",
				type: "view",
			},
			{
				searchSegment: "timeseries",
				template: "DMSTimeSeriesView",
				hashStyle: "typedResource",
			},
			FUSION
		);

		expect(url).toContain(
			"/search/timeseries/cdf_cdm/v1/CogniteTimeSeries/cdf_cdm/ts-001"
		);
		expect(url).toContain("DMSTimeSeriesView");
	});

	it("builds asset DMS search URLs with typed-resource hash", () => {
		const url = generateDmsInstanceFusionUrl(
			"test-asset-001",
			"cdf_cdm",
			{
				space: "test-space",
				version: "0_0_14",
				externalId: "FunctionalLocation",
				type: "view",
			},
			{
				searchSegment: "asset",
				template: "DMSAssetView",
				hashStyle: "typedResource",
			},
			{ ...FUSION, workspace: "flows" }
		);

		expect(url).toContain(
			"/search/asset/test-space/0_0_14/FunctionalLocation/cdf_cdm/test-asset-001"
		);
		expect(url).toContain("workspace=flows");
		expect(url).toMatch(/#searchQuery=.*&searchCategory=.*&preview_instance=/);
		expect(url).toContain("DMSAssetView");
	});

	it("builds notification DMS search URLs matching Fusion generic-view shape", () => {
		const externalId = "notification-7de2d817-16be-43e2-9b0f-b334a7a4592e";
		const url = generateDmsInstanceFusionUrl(
			externalId,
			"test-space",
			{
				space: "cdf_idm",
				version: "v1",
				externalId: "CogniteNotification",
				type: "view",
			},
			{
				template: "DMSGenericView",
				hashStyle: "genericView",
			},
			{ ...FUSION, workspace: "flows" }
		);

		expect(url).toContain(
			`/search/cdf_idm/v1/CogniteNotification/test-space/${externalId}`
		);
		expect(url).not.toContain("/search/notification/");
		expect(url).toContain("workspace=flows");
		expect(url).toContain("DMSGenericView");
		expect(url).toMatch(/#preview_instance=.*&searchQuery=.*&searchCategory=/);
		expect(url).toContain(encodeURIComponent(`"${externalId}"`));
	});
});
