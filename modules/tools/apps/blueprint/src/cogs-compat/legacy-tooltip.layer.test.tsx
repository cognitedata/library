import { render } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import { LAYERS } from "@/utils/layers";

const received: Record<string, unknown>[] = [];
vi.mock("@cognite/cogs-real", () => ({
  Tooltip: (props: Record<string, unknown> & { children?: ReactNode }) => {
    received.push(props);
    return <>{props.children}</>;
  },
}));

const { Tooltip } = await import("./legacy-tooltip");

describe("legacy Tooltip layer", () => {
  it("renders every tooltip into the tooltip container, one layer above menus", () => {
    render(
      <Tooltip content="Link">
        <button type="button">go</button>
      </Tooltip>
    );
    const props = received.at(-1);
    expect(props?.zIndex).toBe(LAYERS.tooltip);
    const appendTo = props?.appendTo as () => Element | null;
    const container = appendTo();
    expect(container?.id).toBe("eos-tooltip-container");
    expect((container as HTMLElement).style.zIndex).toBe(String(LAYERS.tooltip));
    expect(LAYERS.tooltip).toBeGreaterThan(LAYERS.popup);
  });
});
