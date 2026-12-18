import type { CogniteClient } from "@cognite/sdk";
import { screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import {
	InstanceEvidencePreview,
	type InstanceEvidencePreviewProps,
} from "@/components/evidence/InstanceEvidencePreview";
import {
	InstanceDetailsContext,
	type InstanceDetailsContextType,
} from "@/hooks/useInstanceDetails";
import {
	getInstancePreviewConfigForKind,
	getPreviewDisplayPropertiesForView,
	getRelatedAssetView,
} from "@/services/cdfViews";
import { renderWithDeps } from "@/test/renderWithDeps";
import type { ResolvedAsset } from "@/types/asset";

interface PreviewCase {
	label: string;
	props: InstanceEvidencePreviewProps;
	errorMessage: string;
	displayProp: string;
	displayValue: string;
	isRelated: boolean;
}

const workOrderProp =
	getInstancePreviewConfigForKind("workOrder").priorityProperties.find(
		(prop) => prop !== "name" && prop !== "description"
	) ?? "status";

const relatedAssetProp =
	getPreviewDisplayPropertiesForView(getRelatedAssetView("asset"))?.find(
		(prop) => prop !== "name" && prop !== "description"
	) ?? "objectId";

const previewCases: PreviewCase[] = [
	{
		label: "workOrder instance",
		props: { instance: { space: "sp", externalId: "wo-1" }, kind: "workOrder" },
		errorMessage: "Work order fetch failed",
		displayProp: workOrderProp,
		displayValue: "OPEN-WO-1",
		isRelated: false,
	},
	{
		label: "related asset",
		props: {
			instance: { space: "sp", externalId: "asset-1", type: "asset" },
			kind: "related",
		},
		errorMessage: "Related asset fetch failed",
		displayProp: relatedAssetProp,
		displayValue: "PUMP-101-TAG",
		isRelated: true,
	},
];

function renderPreview(
	props: InstanceEvidencePreviewProps,
	overrides: Partial<InstanceDetailsContextType>
) {
	const fakeSdk = {} as CogniteClient;
	const deps: InstanceDetailsContextType = {
		useCogniteSdk: () => fakeSdk,
		fetchAssetDetails: vi.fn(),
		fetchInstancePreviewDetails: vi.fn(),
		fetchRelatedInstanceDetails: vi.fn(),
		...overrides,
	};
	return renderWithDeps(
		InstanceDetailsContext,
		deps,
		<InstanceEvidencePreview {...props} />
	);
}

describe(InstanceEvidencePreview.name, () => {
	it.each(previewCases)(
		"shows loading state while $label details are being fetched",
		({ props, isRelated }) => {
			const neverResolves = vi.fn(() => new Promise<ResolvedAsset>(() => {}));
			renderPreview(
				props,
				isRelated
					? { fetchRelatedInstanceDetails: neverResolves }
					: { fetchInstancePreviewDetails: neverResolves }
			);

			expect(screen.getByText(/Loading .* details/i)).toBeInTheDocument();
		}
	);

	it.each(previewCases)(
		"renders error message when fetching $label details fails",
		async ({ props, errorMessage, isRelated }) => {
			const failingFetch = vi.fn(() => Promise.reject(new Error(errorMessage)));
			renderPreview(
				props,
				isRelated
					? { fetchRelatedInstanceDetails: failingFetch }
					: { fetchInstancePreviewDetails: failingFetch }
			);

			await waitFor(() => {
				expect(screen.getByText(errorMessage)).toBeInTheDocument();
			});
		}
	);

	it.each(previewCases)(
		"renders resolved properties when fetching $label succeeds",
		async ({ props, displayProp, displayValue, isRelated }) => {
			const resolved: ResolvedAsset = {
				space: props.instance.space,
				externalId: props.instance.externalId,
				name: "Resolved Item",
				description: "",
				properties: { [displayProp]: displayValue },
			};
			const succeedingFetch = vi.fn(() => Promise.resolve(resolved));
			renderPreview(
				props,
				isRelated
					? { fetchRelatedInstanceDetails: succeedingFetch }
					: { fetchInstancePreviewDetails: succeedingFetch }
			);

			await waitFor(() => {
				expect(screen.getByText(displayValue)).toBeInTheDocument();
			});
		}
	);
});
