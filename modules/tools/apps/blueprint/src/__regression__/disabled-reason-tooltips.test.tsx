import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { CustomizeMenu } from "@/Blueprint/Blueprint/shape-actions";
import { Tooltip as AuraTooltip, TooltipContent, TooltipTrigger } from "@/components/aura/tooltip";
/**
 * Disabled-control tooltips: the container gives them room (they once wrapped one word per line),
 * one two-line format, and short reasons.
 */
import { tooltipWithReason } from "@/components/tooltipWithReason";
import { CogniteOrnate } from "@/ornate/ornate";
import { Rect } from "@/ornate/shapes";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import type { ReactElement } from "react";
import { describe, expect, it, vi } from "vitest";

import { getTooltipContainer } from "@/utils/ui";

// The cogs stub drops tooltip content; this one shows it while the anchor is hovered.
vi.mock("@cognite/cogs.js", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  Tooltip: (await import("@/test-utils/cogs-real-stub")).Tooltip,
}));

const SRC = join(__dirname, "..");

function sourceFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...sourceFiles(path));
    else if (/\.(ts|tsx)$/.test(entry.name) && !/\.test\./.test(entry.name)) out.push(path);
  }
  return out;
}

describe("reason constants", () => {
  it("every exported *_REASON is at most 40 characters", () => {
    const found: Array<{ name: string; text: string }> = [];
    for (const file of sourceFiles(SRC)) {
      const text = readFileSync(file, "utf8");
      for (const m of text.matchAll(/export const ([A-Z_]*_REASON)\s*=\s*\n?\s*"([^"]*)"/g)) {
        found.push({ name: `${m[1]} (${file.replace(SRC, "src")})`, text: m[2] });
      }
    }
    expect(found.length).toBeGreaterThan(10);
    const tooLong = found.filter((f) => f.text.length > 40).map((f) => `${f.name}: ${f.text}`);
    expect(tooLong).toEqual([]);
  });
});

describe("tooltip container", () => {
  it("covers the viewport and lets pointer events through", () => {
    const container = getTooltipContainer();
    expect(container?.style.inset).toMatch(/^0(px)?$/);
    expect(container?.style.pointerEvents).toBe("none");
    expect(container?.style.position).toBe("fixed");
  });

  it("holds cogs tooltips (appendTo) and aura tooltips", () => {
    const cogs = readFileSync(join(SRC, "cogs-compat/legacy-tooltip.tsx"), "utf8");
    expect(cogs).toContain("appendTo={tooltipAppendTo}");
    expect(cogs).toContain("getTooltipContainer()");

    render(
      <AuraTooltip open>
        <TooltipTrigger asChild>
          <button type="button">Trigger</button>
        </TooltipTrigger>
        <TooltipContent>Aura tip</TooltipContent>
      </AuraTooltip>
    );
    const container = document.getElementById("eos-tooltip-container");
    expect(container).toContainElement(screen.getByTestId("tooltip-content"));
  });

  it("has one CSS rule that sizes and wraps every tooltip in it", () => {
    const css = readFileSync(join(SRC, "style.css"), "utf8");
    const rule = css.match(/#eos-tooltip-container \.cogs-tooltip__content[^{]*\{([^}]*)\}/);
    expect(rule?.[0]).toContain(".MuiTooltip-tooltip");
    expect(rule?.[0]).toContain('[data-slot="tooltip-content"]');
    expect(rule?.[1]).toMatch(/width:\s*max-content/);
    expect(rule?.[1]).toMatch(/max-width:\s*240px/);
    expect(rule?.[1]).toMatch(/white-space:\s*normal/);
    expect(rule?.[1]).toMatch(/overflow-wrap:\s*anywhere/);
    // The one-line tooltips still opt out.
    expect(css).toMatch(/\.legacy-tooltip-nowrap[^{]*\{[^}]*white-space:\s*nowrap/);
  });
});

describe("tooltipWithReason", () => {
  it("renders the name and the reason as two separate lines", () => {
    render(tooltipWithReason("Customize", "Nothing to customize") as ReactElement);
    const name = screen.getByText("Customize");
    const reason = screen.getByText("Nothing to customize");
    expect(name).not.toBe(reason);
    expect(name.parentElement).toBe(reason.parentElement);
    expect(name.parentElement?.className).toContain("tooltip-with-reason");
  });
});

describe("toolbar Customize", () => {
  it("shows its name and reason on separate lines when disabled", async () => {
    mountOrnateContainer("tip-host");
    const ornate = new CogniteOrnate({ container: "#tip-host" });
    ornate.addShape([new Rect({ id: "plain", type: "RECT", width: 60, height: 20 })]);
    const node = ornate.getNodeById("plain", { silent: true }) as Konva.Node;
    render(<CustomizeMenu nodes={[node]} instance={ornate} />);
    await userEvent.hover(document.querySelector("[data-disabled-reason]") as HTMLElement);
    const tooltip = await screen.findByRole("tooltip");
    const lines = tooltip.querySelectorAll(".tooltip-with-reason > span");
    expect([...lines].map((l) => l.textContent)).toEqual(["Customize", "Nothing to customize"]);
  });
});
