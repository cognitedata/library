import { afterEach, describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { getInstanceKindView, getRelatedAssetView } from "@/services/cdfViews";

import {
	buildCanvasFusionUrl,
	generateDmsInstanceFusionUrl,
	getEvidencePreviewFusionUrl,
} from "./fusionUrl";

const FUSION = { subdomain: "test-org", project: "test-project" };

const FILE_PREVIEW = {
	kind: "file" as const,
	ref: { space: "sp", externalId: "ext", name: "Manual" },
};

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
		expect(getEvidencePreviewFusionUrl(FILE_PREVIEW)).toBeNull();
		expect(
			generateDmsInstanceFusionUrl("ts-001", "sp", {
				space: "cdf_cdm",
				version: "v1",
				externalId: "CogniteTimeSeries",
				type: "view",
			})
		).toBeNull();
	});

	it("builds no link when only the org is given", () => {
		expect(
			getEvidencePreviewFusionUrl(FILE_PREVIEW, { subdomain: "test-org" })
		).toBeNull();
	});

	it("does not add a cluster parameter when none is known", () => {
		const url = getEvidencePreviewFusionUrl(FILE_PREVIEW, FUSION);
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

		const url = getEvidencePreviewFusionUrl(FILE_PREVIEW);

		expect(url).toContain(
			"https://test-org.fusion.cognite.com/test-project/search/file/"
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

		const fromReferrer = getEvidencePreviewFusionUrl(FILE_PREVIEW);
		expect(fromReferrer).toContain(
			"https://ref-org.fusion.cognite.com/ref-proj/search/file/"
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
			getEvidencePreviewFusionUrl(FILE_PREVIEW, { project: "anc-proj" })
		).toContain(
			"https://ancestor-org.fusion.cognite.com/anc-proj/search/file/"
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

		expect(getEvidencePreviewFusionUrl(FILE_PREVIEW, { config })).toContain(
			"https://test-org.my-fusion.example.com/test-project/search/file/"
		);
		expect(
			getEvidencePreviewFusionUrl(FILE_PREVIEW, { config: base })
		).toBeNull();
	});

	it("uses the configured search workspace", () => {
		expect(
			getEvidencePreviewFusionUrl(FILE_PREVIEW, { ...FUSION, config })
		).toContain("workspace=my-search-ws");
	});

	it("uses the fallback organization only when the page is not on Fusion", () => {
		const withFallback = createMockAppConfig({
			fusion: { ...base.fusion, fallbackOrganization: "acme" },
		});

		expect(
			getEvidencePreviewFusionUrl(FILE_PREVIEW, {
				project: "p",
				config: withFallback,
			})
		).toContain("https://acme.fusion.cognite.com/p/search/file/");
		expect(
			getEvidencePreviewFusionUrl(FILE_PREVIEW, {
				project: "p",
				config: base,
			})
		).toBeNull();
	});
});

describe("generateDmsInstanceFusionUrl", () => {
	const fileUrl = (
		externalId = "ext",
		space = "sp",
		viewSpace = "cdf_cdm"
	): string | null =>
		generateDmsInstanceFusionUrl(
			externalId,
			space,
			{
				space: viewSpace,
				version: "v1",
				externalId: "CogniteFile",
				type: "view",
			},
			true,
			FUSION
		);

	it.each([
		["industrial-tools workspace", fileUrl(), "workspace=industrial-tools"],
		["externalId", fileUrl("file-ext-001", "sp-instance"), "file-ext-001"],
		["instanceSpace", fileUrl("file-ext-001", "sp-instance"), "sp-instance"],
		["default viewSpace", fileUrl(), "cdf_cdm"],
		["custom viewSpace", fileUrl("ext", "sp", "custom-space"), "custom-space"],
		["DMSFileView template", fileUrl(), "DMSFileView"],
		["searchCategory fragment", fileUrl(), "searchCategory"],
	])("includes %s in file DMS search URL", (_label, url, expected) => {
		expect(url).toContain(expected);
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
			false,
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

describe("getEvidencePreviewFusionUrl", () => {
	it("builds a DMS file fusion URL using the file view from options.config", () => {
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

		const url = getEvidencePreviewFusionUrl(FILE_PREVIEW, {
			...FUSION,
			config: customConfig,
		});
		expect(url).toContain("/search/file/custom_files/v9/CustomFile/sp/ext");
		expect(url).toContain("DMSFileView");
	});

	it.each([
		[
			"relatedAsset (asset)",
			{
				kind: "relatedAsset" as const,
				ref: {
					space: "cdf_cdm",
					externalId: "CXR-GCA-TRLR20",
					name: "Trailer 20",
					type: "asset" as const,
				},
			},
			() => getRelatedAssetView("asset"),
		],
		[
			"relatedAsset (equipment)",
			{
				kind: "relatedAsset" as const,
				ref: {
					space: "cdf_cdm",
					externalId: "eq-1",
					name: "Pump",
					type: "equipment" as const,
				},
			},
			() => getRelatedAssetView("equipment"),
		],
		[
			"notification",
			{
				kind: "notification" as const,
				ref: {
					space: "sp_dm_trigger_test",
					externalId: "notification-7de2d817-16be-43e2-9b0f-b334a7a4592e",
					name: "Test notification",
				},
			},
			() => getInstanceKindView("notification"),
		],
		[
			"workOrder",
			{
				kind: "workOrder" as const,
				ref: { space: "cdf_cdm", externalId: "wo-1", name: "PM02 order" },
			},
			() => getInstanceKindView("workOrder"),
		],
		[
			"timeSeries",
			{
				kind: "timeSeries" as const,
				ref: {
					space: "OPI-CRC-ALL-DAT",
					externalId: "ts-1",
					name: "Pressure",
				},
			},
			() => getInstanceKindView("timeSeries"),
		],
	])(
		"builds a generic-view fusion URL for %s",
		(_label, preview, resolveView) => {
			const view = resolveView();
			const url = getEvidencePreviewFusionUrl(preview, FUSION);

			expect(url).toContain(
				`/search/${view.space}/${view.version}/${view.externalId}/${preview.ref.space}/${preview.ref.externalId}`
			);
			expect(url).toContain("DMSGenericView");
			expect(url).toMatch(
				/#preview_instance=.*&searchQuery=.*&searchCategory=/
			);
			expect(url).toContain(encodeURIComponent(`"${preview.ref.externalId}"`));
		}
	);

	it("returns null for unsupported preview kinds", () => {
		expect(
			getEvidencePreviewFusionUrl(
				{
					kind: "unsupported" as "file",
					ref: { space: "cdf_cdm", externalId: "item-1" },
				},
				FUSION
			)
		).toBeNull();
	});

	it("returns null when ref identifiers are missing", () => {
		expect(
			getEvidencePreviewFusionUrl(
				{
					kind: "file",
					ref: { space: "", externalId: "file-1" },
				},
				FUSION
			)
		).toBeNull();
	});
});

describe("buildCanvasFusionUrl", () => {
	it("returns the expected URL from fallback organization and the page cluster", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			fusion: {
				...base.fusion,
				fallbackOrganization: "acme",
				canvasWorkspace: "my-canvas-ws",
			},
		});
		setLocation({
			hostname: "apps-cdn.cognite.com",
			pathname: "/bundle/index.html",
			search: "",
		});

		const url = buildCanvasFusionUrl("canvas-abc", {
			project: "my-project",
			cluster: "eu-west-1.cognitedata.com",
			config,
		});

		expect(url).toBe(
			"https://acme.fusion.cognite.com/my-project/industrial-canvas/canvas?canvasId=canvas-abc&cluster=eu-west-1.cognitedata.com&workspace=my-canvas-ws"
		);
	});

	it("returns undefined when no cluster can be derived (no westeurope-1 guess)", () => {
		const base = createMockAppConfig();
		const config = createMockAppConfig({
			fusion: {
				...base.fusion,
				fallbackOrganization: "acme",
			},
		});

		const url = buildCanvasFusionUrl("canvas-abc", {
			project: "my-project",
			config,
		});

		expect(url).toBeUndefined();
	});
});
