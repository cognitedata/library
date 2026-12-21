import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { CogniteOrnate } from "@/ornate/ornate";
import { selectedShapesAtom } from "@/ornate/state";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  type RenderWithProvidersOptions,
  renderWithProviders,
} from "@/test-utils/renderWithProviders";
import type { Asset, Timeseries } from "@cognite/sdk";
import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import Konva from "konva";
import type { ReactNode } from "react";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ShapeLinkPopover } from "./ShapeLinkPopover";

vi.mock("@cognite/cogs.js", async (importOriginal) => {
  const actual = await importOriginal<Record<string, unknown>>();
  const { createElement, useState } = await import("react");
  type Instance = { hide: () => void };
  function Dropdown(props: {
    children?: ReactNode;
    content?: ReactNode;
    onShow?: (i: Instance) => void;
    onHidden?: (i: Instance) => void;
  }) {
    const [shown, setShown] = useState(false);
    const instance: Instance = {
      hide: () => {
        setShown(false);
        props.onHidden?.(instance);
      },
    };
    const toggle = () => {
      if (shown) return instance.hide();
      setShown(true);
      props.onShow?.(instance);
    };
    return createElement(
      "div",
      { "data-testid": "dropdown" },
      createElement("div", { onClick: toggle }, props.children),
      shown ? props.content : null
    );
  }
  return { ...actual, Dropdown };
});

vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    resourceType,
    setSelectedResource,
  }: {
    resourceType: "ASSET" | "TIMESERIES";
    setSelectedResource: (resource: Asset | Timeseries) => void;
  }) => (
    <button
      type="button"
      onClick={() =>
        setSelectedResource(
          resourceType === "ASSET"
            ? ({ externalId: "pump-2", name: "Pump 2", id: 2 } as Asset)
            : ({ externalId: "ts-1", name: "Flow", unit: "m3/h" } as Timeseries)
        )
      }
    >
      Pick {resourceType}
    </button>
  ),
}));
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(() => "t"), hideToast: vi.fn() }),
}));

const EDITOR: RenderWithProvidersOptions = {
  mockClient: createMockCogniteClient({ project: "p" }),
  user: { email: "editor@test.com", role: "editor" },
  blueprintService: {
    getAccessRights: () => "WRITE",
  } as unknown as ServiceContextType["blueprintService"],
};

describe("ShapeLinkPanel", () => {
  let ornate: CogniteOrnate;
  let drawing: Konva.Rect;

  beforeEach(() => {
    mountOrnateContainer("shape-link-panel");
    ornate = new CogniteOrnate({ container: "#shape-link-panel" });
    drawing = new Konva.Rect({
      id: "d1",
      name: "drawing",
      type: "RECT",
      userGenerated: true,
      x: 0,
      y: 0,
      width: 40,
      height: 40,
    });
    ornate.layers.main.add(drawing);
  });

  afterEach(() => {
    document.body.innerHTML = "";
  });

  it("links a drawing to an asset and unlinks it", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, undefined);
          set(selectedShapesAtom, [drawing]);
        }}
      >
        <BlueprintContext.Provider
          value={{ ...blueprintContextDefaultValue, ornateViewer: { current: ornate } }}
        >
          <ShapeLinkPopover ornate={ornate} nodes={[drawing]} canEdit />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      EDITOR
    );

    await user.click(screen.getByRole("button", { name: "Link" }));
    expect(screen.getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Link to time series…" })).toBeInTheDocument();
  });
});
