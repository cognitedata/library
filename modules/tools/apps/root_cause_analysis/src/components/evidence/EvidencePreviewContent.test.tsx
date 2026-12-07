import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// EvidencePreviewContent renders child preview components directly without a DI context.
vi.mock("@/components/evidence/FileEvidencePreview", () => ({
	FileEvidencePreview: ({ file }: { file: { externalId: string } }) => (
		<div data-testid="file-preview">{file.externalId}</div>
	),
}));

// EvidencePreviewContent renders child preview components directly without a DI context.
vi.mock("@/components/evidence/TimeSeriesEvidencePreview", () => ({
	TimeSeriesEvidencePreview: ({
		timeSeries,
	}: {
		timeSeries: { externalId: string };
	}) => <div data-testid="ts-preview">{timeSeries.externalId}</div>,
}));

// EvidencePreviewContent renders child preview components directly without a DI context.
vi.mock("@/components/evidence/InstanceEvidencePreview", () => ({
	InstanceEvidencePreview: ({
		instance,
		kind,
	}: {
		instance: { externalId: string };
		kind: string;
	}) => (
		<div data-testid="instance-preview">
			{kind}:{instance.externalId}
		</div>
	),
}));

// EvidencePreviewContent renders child preview components directly without a DI context.
vi.mock("@/components/evidence/RelatedAssetEvidencePreview", () => ({
	RelatedAssetEvidencePreview: ({
		asset,
	}: {
		asset: { externalId: string };
	}) => <div data-testid="related-asset-preview">{asset.externalId}</div>,
}));

import { EvidencePreviewContent } from "@/components/evidence/EvidencePreviewContent";

describe(EvidencePreviewContent.name, () => {
	it("renders FileEvidencePreview for file targets", () => {
		render(
			<EvidencePreviewContent
				preview={{
					kind: "file",
					ref: { space: "sp", externalId: "file-1" },
				}}
			/>
		);

		expect(screen.getByTestId("file-preview")).toHaveTextContent("file-1");
	});

	it("renders TimeSeriesEvidencePreview for timeSeries targets", () => {
		render(
			<EvidencePreviewContent
				preview={{
					kind: "timeSeries",
					ref: { space: "sp", externalId: "ts-1" },
				}}
			/>
		);

		expect(screen.getByTestId("ts-preview")).toHaveTextContent("ts-1");
	});

	it("renders InstanceEvidencePreview for instance preview kinds", () => {
		render(
			<EvidencePreviewContent
				preview={{
					kind: "workOrder",
					ref: { space: "sp", externalId: "wo-1" },
				}}
			/>
		);

		expect(screen.getByTestId("instance-preview")).toHaveTextContent(
			"workOrder:wo-1"
		);
	});

	it("renders RelatedAssetEvidencePreview for relatedAsset targets", () => {
		render(
			<EvidencePreviewContent
				preview={{
					kind: "relatedAsset",
					ref: { space: "sp", externalId: "asset-1", type: "asset" },
				}}
			/>
		);

		expect(screen.getByTestId("related-asset-preview")).toHaveTextContent(
			"asset-1"
		);
	});
});
