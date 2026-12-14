import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { CogniteOrnate } from "@/ornate";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { FileInfo } from "@cognite/sdk";
import userEvent from "@testing-library/user-event";
import type { MutableRefObject } from "react";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { SearchNavigator } from "./SearchNavigator";

const searchQueryState = {
  data: undefined as
    | {
        files: FileInfo[];
        assets: Array<{ externalId: string; id: number; name: string }>;
        timeseries: Array<{ externalId: string; id: number; name: string }>;
      }
    | undefined,
  isLoading: false,
};

// Consumed via a direct hook import; stubbed so the test controls search results without live CDF queries.
vi.mock("@/Blueprint/hooks/useQuery/useSearchQuery", () => ({
  useSearchQuery: () => searchQueryState,
}));

function renderSearchNavigator(
  searchString = "pump",
  props?: Partial<{
    onAddFile: () => void;
    onShapeClicked: (id: string) => void;
    canAddDocuments?: boolean;
  }>
) {
  const onAddFile = props?.onAddFile ?? vi.fn();
  const onShapeClicked = props?.onShapeClicked ?? vi.fn();
  const ornateViewer = {
    current: {
      export: () => [
        makeCanvasShape({
          attrs: {
            id: "file-shape-1",
            type: "FILE_URL",
            fileReference: { externalId: "file-on-canvas", id: "42" },
          },
        }),
        makeCanvasShape({
          attrs: {
            id: "asset-shape-1",
            type: "RECT",
            coreAssetExternalId: "asset-on-canvas",
            coreAssetName: "Canvas Asset",
          },
        }),
        makeCanvasShape({
          attrs: {
            id: "ts-shape-1",
            type: "RECT",
            coreTimeseriesExternalId: "ts-on-canvas",
            coreTimeseriesName: "Canvas TS",
          },
        }),
      ],
    } as unknown as CogniteOrnate,
  } as MutableRefObject<CogniteOrnate | undefined>;

  const blueprint = makeBlueprintDefinition({
    ornateShapes: ornateViewer.current?.export() ?? [],
  });

  return {
    onAddFile,
    onShapeClicked,
    ...renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(activeBlueprintAtom, blueprint)}>
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <SearchNavigator
            searchString={searchString}
            onAddFile={onAddFile}
            canAddDocuments={props?.canAddDocuments ?? true}
            onShapeClicked={onShapeClicked}
            onExistingFileClicked={vi.fn()}
          />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("SearchNavigator", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    searchQueryState.isLoading = false;
    searchQueryState.data = undefined;
  });

  it("shows loader while search is in progress", () => {
    searchQueryState.isLoading = true;
    const { container } = renderSearchNavigator("pump");
    expect(container.querySelector('[data-cogs-stub="Icon"]')).toBeInTheDocument();
  });

  it("shows empty message when search returns no rows", () => {
    searchQueryState.data = { files: [], assets: [], timeseries: [] };
    renderSearchNavigator("nothing");
    expect(screen.getByText("No resources found")).toBeInTheDocument();
  });

  it("navigates to on-canvas document via shape click", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "file-on-canvas",
          id: 42,
          name: "On canvas doc",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onShapeClicked } = renderSearchNavigator("canvas");
    await userEvent.click(screen.getByText("On canvas doc"));
    expect(onShapeClicked).toHaveBeenCalledWith("file-shape-1");
  });

  it("offers add for documents not yet on blueprint", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-file",
          id: 99,
          name: "New document",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onAddFile } = renderSearchNavigator("new");
    await userEvent.click(screen.getByLabelText("Add document to blueprint"));
    expect(onAddFile).toHaveBeenCalledWith(expect.objectContaining({ externalId: "new-file" }));
  });

  it("hides Add button and ignores row click when canAddDocuments is false", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-file",
          id: 99,
          name: "New document",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onAddFile } = renderSearchNavigator("new", { canAddDocuments: false });
    expect(screen.queryByLabelText("Add document to blueprint")).toBeNull();

    await userEvent.click(screen.getByText("New document"));
    expect(onAddFile).not.toHaveBeenCalled();
  });

  it("calls onAddFile when row is clicked and canAddDocuments is true", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-file-2",
          id: 100,
          name: "Click to add doc",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onAddFile } = renderSearchNavigator("click", { canAddDocuments: true });
    await userEvent.click(screen.getByText("Click to add doc"));
    expect(onAddFile).toHaveBeenCalledWith(expect.objectContaining({ externalId: "new-file-2" }));
  });

  it("includes blueprint timeseries from live ornate export", () => {
    searchQueryState.data = { files: [], assets: [], timeseries: [] };
    renderSearchNavigator("canvas ts");
    expect(screen.getByText("Canvas TS")).toBeInTheDocument();
  });

  it("navigates to on-canvas asset via shape click", async () => {
    searchQueryState.data = {
      files: [],
      assets: [
        {
          externalId: "asset-on-canvas",
          id: 7,
          name: "Canvas Asset",
        } as never,
      ],
      timeseries: [],
    };
    const { onShapeClicked } = renderSearchNavigator("canvas");
    await userEvent.click(screen.getByText("Canvas Asset"));
    expect(onShapeClicked).toHaveBeenCalledWith("asset-shape-1");
  });

  it("navigates to on-canvas timeseries from CDF search results", async () => {
    searchQueryState.data = {
      files: [],
      assets: [],
      timeseries: [
        {
          externalId: "ts-on-canvas",
          id: 8,
          name: "Canvas TS",
        } as never,
      ],
    };
    const { onShapeClicked } = renderSearchNavigator("canvas");
    await userEvent.click(screen.getByText("Canvas TS"));
    expect(onShapeClicked).toHaveBeenCalledWith("ts-shape-1");
  });

  it("shows empty message when search returns no matches", () => {
    searchQueryState.data = { files: [], assets: [], timeseries: [] };
    renderSearchNavigator("   ");
    expect(screen.getByText("No resources found")).toBeInTheDocument();
  });

  it("matches documents on canvas by numeric file id when externalId differs", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "other-ext",
          id: 42,
          name: "Matched by id",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onShapeClicked } = renderSearchNavigator("matched");
    await userEvent.click(screen.getByText("Matched by id"));
    expect(onShapeClicked).toHaveBeenCalledWith("file-shape-1");
  });

  it("shows file subtitle from description and category", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-file",
          id: 99,
          name: "Spec sheet",
          description: "Pump manual",
          metadata: { category: "application/pdf" },
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("spec");
    expect(screen.getByText(/Pump manual/)).toBeInTheDocument();
  });

  it("navigates via keyboard Enter on result row", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "file-on-canvas",
          id: 42,
          name: "Keyboard doc",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onShapeClicked } = renderSearchNavigator("keyboard");
    const row = screen.getByText("Keyboard doc").closest('[role="button"]')!;
    row.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
    expect(onShapeClicked).toHaveBeenCalledWith("file-shape-1");
  });

  it("matches timeseries with namespaced external ids on canvas", async () => {
    const ornateViewer = {
      current: {
        export: () => [
          makeCanvasShape({
            attrs: {
              id: "ts-slash",
              type: "RECT",
              coreTimeseriesExternalId: "space/tag-pressure",
              coreTimeseriesName: "Slash TS",
            },
          }),
        ],
      } as unknown as CogniteOrnate,
    } as MutableRefObject<CogniteOrnate | undefined>;

    searchQueryState.data = {
      files: [],
      assets: [],
      timeseries: [{ externalId: "tag-pressure", id: 9, name: "Slash TS" } as never],
    };

    const onShapeClicked = vi.fn();
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) =>
          set(
            activeBlueprintAtom,
            makeBlueprintDefinition({ ornateShapes: ornateViewer.current?.export() ?? [] })
          )
        }
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <SearchNavigator
            searchString="slash"
            onAddFile={vi.fn()}
            onExistingFileClicked={vi.fn()}
            onShapeClicked={onShapeClicked}
          />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.click(screen.getByText("Slash TS"));
    expect(onShapeClicked).toHaveBeenCalledWith("ts-slash");
  });

  it("filters out CDF assets that are not on the blueprint", () => {
    searchQueryState.data = {
      files: [],
      assets: [{ externalId: "off-canvas-asset", id: 3, name: "Off canvas" } as never],
      timeseries: [],
    };
    renderSearchNavigator("off");
    expect(screen.queryByText("Off canvas")).not.toBeInTheDocument();
  });

  it("navigates via keyboard Space on result row", async () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "file-on-canvas",
          id: 42,
          name: "Space doc",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    const { onShapeClicked } = renderSearchNavigator("space");
    const row = screen.getByText("Space doc").closest('[role="button"]')!;
    row.dispatchEvent(new KeyboardEvent("keydown", { key: " ", bubbles: true }));
    expect(onShapeClicked).toHaveBeenCalledWith("file-shape-1");
  });

  it("sorts on-canvas documents before off-canvas add rows", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-file",
          id: 99,
          name: "AAA Off canvas",
          metadata: {},
        } as unknown as FileInfo,
        {
          externalId: "file-on-canvas",
          id: 42,
          name: "ZZZ On canvas",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("z");
    const onCanvas = screen.getByText("ZZZ On canvas");
    const offCanvas = screen.getByText("AAA Off canvas");
    expect(
      onCanvas.compareDocumentPosition(offCanvas) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
  });

  it("uses blueprint ornateShapes when live ornate export is empty", () => {
    const shape = makeCanvasShape({
      attrs: {
        id: "atom-ts-1",
        type: "RECT",
        coreTimeseriesExternalId: "atom-pressure",
        coreTimeseriesName: "Atom TS",
      },
    });
    const ornateViewer = {
      current: { export: () => [] } as unknown as CogniteOrnate,
    } as MutableRefObject<CogniteOrnate | undefined>;

    searchQueryState.data = { files: [], assets: [], timeseries: [] };

    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) =>
          set(activeBlueprintAtom, makeBlueprintDefinition({ ornateShapes: [shape] }))
        }
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <SearchNavigator
            searchString="atom"
            onAddFile={vi.fn()}
            onExistingFileClicked={vi.fn()}
            onShapeClicked={vi.fn()}
          />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Atom TS")).toBeInTheDocument();
  });

  it("shows document externalId when name is missing", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "ext-only-doc",
          id: 11,
          name: "",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("ext");
    expect(screen.getByText("ext-only-doc")).toBeInTheDocument();
  });

  it("skips search files without externalId or id", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "",
          id: 0,
          name: "Invalid file",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("invalid");
    expect(screen.queryByText("Invalid file")).not.toBeInTheDocument();
    expect(screen.getByText("No resources found")).toBeInTheDocument();
  });

  it("shows asset externalId fallback when name is missing", () => {
    searchQueryState.data = {
      files: [],
      assets: [{ externalId: "asset-on-canvas", id: 7, name: "" } as never],
      timeseries: [],
    };
    renderSearchNavigator("asset-on-canvas");
    expect(screen.getByText("asset-on-canvas")).toBeInTheDocument();
  });

  it("sorts exact name matches ahead of partial matches", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "new-partial",
          id: 50,
          name: "pump station",
          metadata: {},
        } as unknown as FileInfo,
        {
          externalId: "new-exact",
          id: 51,
          name: "pump",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("pump");
    const exact = screen.getByText("pump");
    const partial = screen.getByText("pump station");
    expect(exact.compareDocumentPosition(partial) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("uses document fallback title when name and externalId are empty", () => {
    searchQueryState.data = {
      files: [
        {
          externalId: "",
          id: 77,
          name: "",
          metadata: {},
        } as unknown as FileInfo,
      ],
      assets: [],
      timeseries: [],
    };
    renderSearchNavigator("doc");
    expect(screen.getByText("Document")).toBeInTheDocument();
  });
});
