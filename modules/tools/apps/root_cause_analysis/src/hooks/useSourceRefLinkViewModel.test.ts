import { renderHook } from "@testing-library/react";
import { type ComponentType, createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import {
	createEmptyByKind,
	SourceRefLinkViewModelContext,
	SourceRefResolverContext,
	useSourceRefLinkViewModel,
	ValidSourceRefsContext,
} from "@/hooks/useSourceRefLinkViewModel";

function createWrapper(
	byKind = createEmptyByKind(),
	ensureResolved = vi.fn()
): ComponentType<{ children: ReactNode }> {
	const ctx = {
		useEvidencePreview: vi.fn(() => ({
			preview: null,
			openPreview: vi.fn(),
			closePreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: () => false,
		})),
	};

	return ({ children }) =>
		createElement(
			SourceRefLinkViewModelContext.Provider,
			{ value: ctx },
			createElement(
				ValidSourceRefsContext.Provider,
				{
					value: {
						byKind,
						relatedAssets: new Set<string>(),
						assetTypes: {},
						displayNames: {},
					},
				},
				createElement(
					SourceRefResolverContext.Provider,
					{ value: { ensureResolved } },
					children
				)
			)
		);
}

describe(useSourceRefLinkViewModel.name, () => {
	it("does not resolve a ref when the space does not match", () => {
		const byKind = createEmptyByKind();
		byKind.timeSeries = new Set(["real_space:TS-001"]);
		const ensureResolved = vi.fn();

		const { result } = renderHook(
			() =>
				useSourceRefLinkViewModel({
					href: "https://cdf-source-ref/timeseries/WRONG_SPACE/TS-001",
					children: "PressureTag",
				}),
			{ wrapper: createWrapper(byKind, ensureResolved) }
		);

		expect(result.current.isResolved).toBe(false);
	});

	it("resolves a ref when both space and externalId match exactly", () => {
		const byKind = createEmptyByKind();
		byKind.timeSeries = new Set(["real_space:TS-001"]);
		const ensureResolved = vi.fn();

		const { result } = renderHook(
			() =>
				useSourceRefLinkViewModel({
					href: "https://cdf-source-ref/timeseries/real_space/TS-001",
					children: "PressureTag",
				}),
			{ wrapper: createWrapper(byKind, ensureResolved) }
		);

		expect(result.current.isResolved).toBe(true);
	});
});
