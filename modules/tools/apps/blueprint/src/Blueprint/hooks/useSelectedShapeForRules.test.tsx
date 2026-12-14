import { useSelectedShapeForRules } from "@/Blueprint/hooks/useSelectedShapeForRules";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { CogniteOrnate } from "@/ornate";
import { selectedShapesAtom } from "@/ornate/state";
import { createMockOrnateViewer } from "@/test-utils/konva-mock";
import { act, renderHook, waitFor } from "@testing-library/react";
import Konva from "konva";
import type { MutableRefObject, ReactNode } from "react";
import { RecoilRoot } from "recoil";
import { describe, expect, it } from "vitest";

function assetNode(id = "shape-asset") {
  return new Konva.Rect({
    id,
    type: "RECT",
    coreAssetExternalId: "asset-1",
    coreAssetSpace: "cdf_cdm",
    overlapGroupSize: 2,
  });
}

function timeseriesNode(id = "shape-ts") {
  return new Konva.Rect({
    id,
    type: "RECT",
    coreTimeseriesExternalId: "ts-1",
  });
}

function fileNode(id = "shape-file") {
  return new Konva.Rect({
    id,
    type: "RECT",
    coreFileExternalId: "file-1",
  });
}

function renderShapeHook(
  options: {
    atomNodes?: Konva.Node[];
    ornate?: CogniteOrnate;
  } = {}
) {
  const ornateViewer = {
    current: options.ornate,
  } as MutableRefObject<CogniteOrnate | undefined>;

  function Wrapper({ children }: { children: ReactNode }) {
    return (
      <RecoilRoot
        initializeState={({ set }) => {
          if (options.atomNodes) {
            set(selectedShapesAtom, options.atomNodes as never);
          }
        }}
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          {children}
        </BlueprintContext.Provider>
      </RecoilRoot>
    );
  }

  return renderHook(() => useSelectedShapeForRules(), { wrapper: Wrapper });
}

describe("useSelectedShapeForRules", () => {
  it("returns undefined when no selection", () => {
    const { result } = renderShapeHook();
    expect(result.current).toBeUndefined();
  });

  it("maps asset shape from Recoil atom", () => {
    const { result } = renderShapeHook({ atomNodes: [assetNode()] });
    expect(result.current).toMatchObject({
      id: "shape-asset",
      instanceType: "Asset",
      resourceType: "asset",
      resourceExternalId: "asset-1",
      linkedResourceCount: 1,
      overlapGroupSize: 2,
    });
  });

  it("maps timeseries shape from Recoil atom", () => {
    const { result } = renderShapeHook({ atomNodes: [timeseriesNode()] });
    expect(result.current).toMatchObject({
      id: "shape-ts",
      instanceType: "Time Series",
      resourceType: "timeseries",
      resourceExternalId: "ts-1",
    });
  });

  it("maps file shape from Recoil atom", () => {
    const { result } = renderShapeHook({ atomNodes: [fileNode()] });
    expect(result.current).toMatchObject({
      id: "shape-file",
      instanceType: "File",
      resourceType: "file",
      resourceExternalId: "file-1",
    });
  });

  it("prefers asset when multiple core ids are present", () => {
    const multi = new Konva.Rect({
      id: "multi",
      type: "RECT",
      coreAssetExternalId: "asset-a",
      coreTimeseriesExternalId: "ts-a",
      coreFileExternalId: "file-a",
    });
    const { result } = renderShapeHook({ atomNodes: [multi] });
    expect(result.current?.instanceType).toBe("Asset");
    expect(result.current?.linkedResourceCount).toBe(3);
  });

  it("falls back to transformer node when atom is empty", () => {
    const { ornate, mainLayer, transformer } = createMockOrnateViewer();
    const node = assetNode("from-transformer");
    mainLayer.add(node);
    transformer.nodes([node]);

    const { result } = renderShapeHook({ ornate });
    expect(result.current?.id).toBe("from-transformer");
    expect(result.current?.resourceType).toBe("asset");
  });

  it("prefers atom selection over transformer", () => {
    const { ornate, mainLayer, transformer } = createMockOrnateViewer();
    const transformerNode = assetNode("from-transformer");
    const atomNode = timeseriesNode("from-atom");
    mainLayer.add(transformerNode);
    transformer.nodes([transformerNode]);

    const { result } = renderShapeHook({
      atomNodes: [atomNode],
      ornate,
    });
    expect(result.current?.id).toBe("from-atom");
  });

  it("updates when transformer fires nodes-update", async () => {
    const { ornate, mainLayer, transformer } = createMockOrnateViewer();

    const { result } = renderShapeHook({ ornate });
    expect(result.current).toBeUndefined();

    const node = fileNode("after-update");
    mainLayer.add(node);

    act(() => {
      transformer.setSelectedNodes([node as never]);
    });

    await waitFor(() => {
      expect(result.current?.resourceType).toBe("file");
    });
  });

  it("returns undefined resource fields for shape with no linked resources", () => {
    const bare = new Konva.Rect({ id: "bare", type: "RECT" });
    const { result } = renderShapeHook({ atomNodes: [bare] });
    expect(result.current).toMatchObject({
      id: "bare",
      instanceType: undefined,
      resourceType: undefined,
      linkedResourceCount: 0,
    });
  });
});
