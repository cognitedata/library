import { act, renderHook } from "@testing-library/react";
import type {
	ComponentType,
	MouseEvent as ReactMouseEvent,
	ReactNode,
} from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	createEmptyByKind,
	SourceRefLinkViewModelContext,
	type SourceRefLinkViewModelContextType,
	SourceRefResolverContext,
	useSourceRefLinkViewModel,
	type ValidSourceRefs,
	ValidSourceRefsContext,
} from "@/hooks/useSourceRefLinkViewModel";

const mockOpenPreview = vi.fn();
const mockEnsureResolved = vi.fn();

function createWrapper(
	validRefs: Partial<ValidSourceRefs> = {}
): ComponentType<{ children: ReactNode }> {
	const value: ValidSourceRefs = {
		byKind: createEmptyByKind(),
		relatedAssets: new Set(),
		assetTypes: {},
		displayNames: {},
		...validRefs,
	};
	const mockContext: SourceRefLinkViewModelContextType = {
		useEvidencePreview: vi.fn(() => ({
			preview: null,
			openPreview: mockOpenPreview,
			closePreview: vi.fn(),
			togglePreview: vi.fn(),
			isPreviewOpen: () => false,
		})),
	};
	return ({ children }) => (
		<SourceRefLinkViewModelContext.Provider value={mockContext}>
			<ValidSourceRefsContext.Provider value={value}>
				<SourceRefResolverContext.Provider
					value={{ ensureResolved: mockEnsureResolved }}
				>
					{children}
				</SourceRefResolverContext.Provider>
			</ValidSourceRefsContext.Provider>
		</SourceRefLinkViewModelContext.Provider>
	);
}

function makeClickEvent(): ReactMouseEvent {
	const event: Partial<ReactMouseEvent> = { preventDefault: vi.fn() };
	return event as ReactMouseEvent;
}

describe(useSourceRefLinkViewModel.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("returns unresolved state and triggers ensureResolved when ref is not in cache", () => {
		const href = "https://cdf-source-ref/timeseries/sp_test/TS-001";
		const { result } = renderHook(
			() => useSourceRefLinkViewModel({ href, children: "PressureTag" }),
			{ wrapper: createWrapper() }
		);

		expect(result.current.hasHref).toBe(true);
		expect(result.current.isResolved).toBe(false);
		expect(result.current.badgeType).toBeNull();
		expect(result.current.linkLabel).toBe("PressureTag");
		expect(mockEnsureResolved).toHaveBeenCalledWith({
			type: "timeseries",
			space: "sp_test",
			externalId: "TS-001",
		});
	});

	it("resolves a cached registry ref and opens preview on click", () => {
		const byKind = createEmptyByKind();
		byKind.timeSeries = new Set(["sp_test:TS-001"]);
		const href = "https://cdf-source-ref/timeseries/sp_test/TS-001";

		const { result } = renderHook(
			() => useSourceRefLinkViewModel({ href, children: "PressureTag" }),
			{
				wrapper: createWrapper({
					byKind,
					displayNames: { "sp_test:TS-001": "PI-PRESSURE" },
				}),
			}
		);

		expect(result.current.isResolved).toBe(true);
		expect(result.current.badgeType).toBe("timeseries");
		expect(result.current.displayName).toBe("PI-PRESSURE");
		expect(mockEnsureResolved).not.toHaveBeenCalled();

		const event = makeClickEvent();
		act(() => {
			result.current.handleClick(event);
		});

		expect(event.preventDefault).toHaveBeenCalledTimes(1);
		expect(mockOpenPreview).toHaveBeenCalledWith({
			kind: "timeSeries",
			ref: { space: "sp_test", externalId: "TS-001", name: "PI-PRESSURE" },
		});
	});

	it("uses resolved equipment type when an asset link matches equipment in cache", () => {
		const href = "https://cdf-source-ref/asset/cdf_cdm/eq-1";
		const { result } = renderHook(
			() => useSourceRefLinkViewModel({ href, children: "Compressor" }),
			{
				wrapper: createWrapper({
					relatedAssets: new Set(["cdf_cdm:eq-1"]),
					assetTypes: { "cdf_cdm:eq-1": "equipment" },
					displayNames: { "cdf_cdm:eq-1": "Compressor" },
				}),
			}
		);

		expect(result.current.isResolved).toBe(true);
		expect(result.current.badgeType).toBe("equipment");

		const event = makeClickEvent();
		act(() => {
			result.current.handleClick(event);
		});

		expect(mockOpenPreview).toHaveBeenCalledWith({
			kind: "relatedAsset",
			ref: {
				space: "cdf_cdm",
				externalId: "eq-1",
				type: "equipment",
				name: "Compressor",
			},
		});
	});

	it("returns hasHref false when href is omitted", () => {
		const { result } = renderHook(
			() => useSourceRefLinkViewModel({ children: "Plain text" }),
			{ wrapper: createWrapper() }
		);

		expect(result.current.hasHref).toBe(false);
		expect(result.current.isResolved).toBe(false);
		expect(mockEnsureResolved).not.toHaveBeenCalled();
	});

	it.each([
		["https://cdf-source-ref/file/sp/AB%"],
		["https://cdf-source-ref/file/sp/%zz"],
		["https://cdf-source-ref/file/%/x"],
	])("does not throw for malformed percent-encoding in href %s", (href) => {
		expect(() =>
			renderHook(
				() => useSourceRefLinkViewModel({ href, children: "LinkText" }),
				{ wrapper: createWrapper() }
			)
		).not.toThrow();
	});
});
