import * as tabler from "@tabler/icons-react";
import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { ACTION_UI } from "@/ornate/actions/ui-meta";
import { toolDisplay } from "@/ornate/react/components/toolbar/toolbar";

import { ICON_GLYPHS, resolveIconElement } from "./icon-map";

const tablerComponents = new Set<unknown>(Object.values(tabler));

describe("ICON_MAP", () => {
  it("resolves every name to a Tabler icon", () => {
    for (const [name, glyph] of Object.entries(ICON_GLYPHS)) {
      expect(tablerComponents.has(glyph), `${name} is not a Tabler icon`).toBe(true);
    }
  });

  it("renders an svg for every name (16px, stroke 1.75)", () => {
    for (const name of Object.keys(ICON_GLYPHS)) {
      const { container, unmount } = render(<div>{resolveIconElement(name)}</div>);
      const svg = container.querySelector("svg");
      expect(svg, name).not.toBeNull();
      expect(svg?.getAttribute("width")).toBe("16");
      expect(svg?.getAttribute("stroke-width")).toBe("1.75");
      unmount();
    }
  });

  it("knows every icon used by canvas actions and tools", () => {
    const names = [
      ...Object.values(ACTION_UI).map((a) => a.icon),
      ...Object.values(toolDisplay).flatMap((d) => (d ? [d.icon] : [])),
      "ShowHide",
    ];
    for (const name of names) expect(ICON_GLYPHS[name], name).toBeDefined();
  });

  it("keeps the agreed tool glyphs (open hand, polygon path with open corner circles, text-recognition T)", () => {
    expect(ICON_GLYPHS.ToolHand).toBe(tabler.IconHandStop);
    expect(ICON_GLYPHS.ToolPath).toBe(tabler.IconPolygon);
    expect(ICON_GLYPHS.ToolText).toBe(tabler.IconTextRecognition);
  });

  it("falls back to an unknown-icon placeholder instead of throwing", () => {
    const { container } = render(<div>{resolveIconElement("DoesNotExist")}</div>);
    expect(container.querySelector("[data-unknown-icon='DoesNotExist']")).not.toBeNull();
  });
});
