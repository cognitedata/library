import type { EdgeDefinition } from "@cognite/sdk";
import { renderHook, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { useDocumentAnnotations } from "./useDocumentAnnotations";

const query = vi.fn();
const client = {
	project: "test-project",
	instances: { query },
};

beforeEach(() => {
	query.mockReset();
});

afterEach(() => installAppConfig(createMockAppConfig()));

describe(useDocumentAnnotations.name, () => {
	it("schedules the annotation query through cdfTaskRunner", async () => {
		const edge: EdgeDefinition = {
			instanceType: "edge",
			space: "cdf_cdm",
			externalId: "annotation-1",
			version: 1,
			createdTime: 0,
			lastUpdatedTime: 0,
			type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
			startNode: { space: "cdf_cdm", externalId: "file-1" },
			endNode: { space: "cdf_cdm", externalId: "asset-1" },
			properties: {
				cdf_cdm: {
					"CogniteDiagramAnnotation/v1": {
						status: "Approved",
						startNodeText: "PUMP-001",
						startNodeXMin: 0.1,
						startNodeXMax: 0.4,
						startNodeYMin: 0.2,
						startNodeYMax: 0.6,
						startNodePageNumber: 2,
					},
				},
			},
		};
		query.mockResolvedValue({
			items: { annotations: [edge] },
		});
		const schedule = vi.spyOn(cdfTaskRunner, "schedule");

		const { result } = renderHook(() =>
			useDocumentAnnotations(
				client,
				{ space: "cdf_cdm", externalId: "file-1" },
				2
			)
		);

		await waitFor(() => expect(result.current.annotations).toHaveLength(1));

		expect(schedule).toHaveBeenCalledOnce();
		expect(result.current.annotations[0]).toMatchObject({
			id: "cdf_cdm:file-1-cdf_cdm-annotation-1",
			x: 0.1,
			y: 0.2,
			page: 2,
			resourceType: "asset",
			linkedResource: { space: "cdf_cdm", externalId: "asset-1" },
			text: "PUMP-001",
			annotationType: "diagrams.AssetLink",
		});
		expect(result.current.annotations[0]?.width).toBeCloseTo(0.3);
		expect(result.current.annotations[0]?.height).toBeCloseTo(0.4);
	});

	it("reads the annotation view and query limit from the config", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				dataModel: {
					views: {
						...base.dataModel.views,
						diagramAnnotation: {
							space: "my_core",
							externalId: "MyAnnotation",
							version: "v2",
						},
					},
				},
				limits: { ...base.limits, annotationQueryLimit: 5 },
			})
		);
		const edge: EdgeDefinition = {
			instanceType: "edge",
			space: "my_core",
			externalId: "annotation-1",
			version: 1,
			createdTime: 0,
			lastUpdatedTime: 0,
			type: { space: "my_core", externalId: "diagrams.AssetLink" },
			startNode: { space: "my_core", externalId: "file-1" },
			endNode: { space: "my_core", externalId: "asset-1" },
			properties: {
				my_core: {
					"MyAnnotation/v2": { status: "Approved", startNodePageNumber: 1 },
				},
			},
		};
		query.mockResolvedValue({ items: { annotations: [edge] } });

		const { result } = renderHook(() =>
			useDocumentAnnotations(
				client,
				{ space: "my_core", externalId: "file-1" },
				1
			)
		);

		await waitFor(() => expect(result.current.annotations).toHaveLength(1));

		const request = query.mock.calls[0]?.[0];
		expect(request.select.annotations.sources[0].source).toEqual({
			type: "view",
			space: "my_core",
			externalId: "MyAnnotation",
			version: "v2",
		});
		expect(request.with.annotations.limit).toBe(5);
		expect(request.select.annotations.limit).toBe(5);
	});

	it("stops pagination at config.limits.annotationMaxRecords and logs a warning", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				limits: {
					...base.limits,
					annotationQueryLimit: 2,
					annotationMaxRecords: 3,
				},
			})
		);
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});

		let pageIndex = 0;
		query.mockImplementation(async () => {
			pageIndex += 1;
			if (pageIndex > 50) {
				throw new Error("Infinite pagination loop was not capped");
			}
			const makeEdge = (idx: number): EdgeDefinition => ({
				instanceType: "edge",
				space: "cdf_cdm",
				externalId: `annotation-${pageIndex}-${idx}`,
				version: 1,
				createdTime: 0,
				lastUpdatedTime: 0,
				type: { space: "cdf_cdm", externalId: "diagrams.AssetLink" },
				startNode: { space: "cdf_cdm", externalId: "file-capped" },
				endNode: { space: "cdf_cdm", externalId: `asset-${pageIndex}-${idx}` },
				properties: {
					cdf_cdm: {
						"CogniteDiagramAnnotation/v1": {
							status: "Approved",
							startNodePageNumber: 1,
						},
					},
				},
			});
			return {
				items: { annotations: [makeEdge(1), makeEdge(2)] },
				nextCursor: { annotations: `cursor-${pageIndex}` },
			};
		});

		const { result } = renderHook(() =>
			useDocumentAnnotations(
				client,
				{ space: "cdf_cdm", externalId: "file-capped" },
				1
			)
		);

		await waitFor(() => expect(result.current.isLoading).toBe(false));

		expect(result.current.error).toBeNull();
		expect(result.current.annotations).toHaveLength(3);
		expect(query).toHaveBeenCalledTimes(2);
		expect(warnSpy).toHaveBeenCalled();

		warnSpy.mockRestore();
	});
});
