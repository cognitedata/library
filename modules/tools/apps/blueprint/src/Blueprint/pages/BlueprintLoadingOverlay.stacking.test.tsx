import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { RestoreConflictsModal } from "@/Blueprint/components/RestoreConflictsModal/RestoreConflictsModal";
import type { RestoreConflict } from "@/Blueprint/utils/pending-save/draft-merge";
import { BLOCKING_DIALOG_CLASS } from "@/cogs-compat/legacy-modal";
import { LAYERS, LAYER_CLASS } from "@/utils/layers";
import { render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import { BlueprintLoadingOverlay, WAITING_FOR_CHOICE_LABEL } from "./BlueprintLoadingOverlay";

/**
 * REGRESSION: "Keep your unsaved changes?" opened under the loading overlay. The page's load waits
 * for its answer, so the overlay never went away and nobody could answer: the blueprint never
 * opened. The dialog now sits on the blocking layer, above the overlay.
 */

// The dialog goes through the real compat Modal (which picks the layer class); the Cogs modal
// under it is a stand-in with the real markup: a static root holding the backdrop and the dialog.
vi.mock("@cognite/cogs-real", () => ({
  Modal: ({
    visible,
    className,
    title,
    children,
  }: { visible?: boolean; className?: string; title?: ReactNode; children?: ReactNode }) =>
    visible ? (
      <div className="cogs-v11 cogs-modal-root">
        <div className="cogs-v11 cogs-modal-backdrop" />
        <div className={["cogs-v11", "cogs-modal", className].filter(Boolean).join(" ")}>
          <h2>{title}</h2>
          {children}
        </div>
      </div>
    ) : null,
}));

vi.mock("@cognite/cogs.js", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  Modal: (await import("@/cogs-compat/legacy-modal")).Modal,
}));

const conflicts: RestoreConflict[] = [
  { key: "s:a", label: "Rectangle A", kind: "shape", local: { x: 1 }, server: { x: 2 } },
];

/** Every style.css rule whose selector names `className`, with its z-index. */
function cssRulesFor(className: string): { selector: string; zIndex: number }[] {
  const css = readFileSync(resolve(__dirname, "../../style.css"), "utf8");
  const rules: { selector: string; zIndex: number }[] = [];
  const rule = /([^{}]+)\{([^}]*)\}/g;
  for (let match = rule.exec(css); match; match = rule.exec(css)) {
    const selectors = match[1].replace(/\/\*[\s\S]*?\*\//g, "").trim();
    const z = /z-index:\s*(\d+)/.exec(match[2]);
    if (!z || !selectors.includes(className)) continue;
    for (const selector of selectors.split(",")) {
      rules.push({ selector: selector.trim(), zIndex: Number(z[1]) });
    }
  }
  return rules;
}

describe("loading overlay and the restore conflicts dialog", () => {
  it("puts the dialog above the overlay, and the overlay waits for the choice without a spinner", () => {
    render(
      <>
        <BlueprintLoadingOverlay variant="loading" loadActiveStepIndex={2} waitingForChoice />
        <RestoreConflictsModal conflicts={conflicts} onResolve={() => undefined} />
      </>
    );

    const overlay = document.querySelector('[aria-busy="true"]');
    expect(overlay?.classList.contains(LAYER_CLASS.overlay)).toBe(true);

    const dialog = screen.getByText("Keep your unsaved changes?").closest(".cogs-modal");
    expect(dialog).not.toBeNull();
    expect(dialog?.classList.contains(BLOCKING_DIALOG_CLASS)).toBe(true);

    // The style.css rule that lifts the dialog matches the rendered element and beats the overlay.
    const dialogRule = cssRulesFor(BLOCKING_DIALOG_CLASS).find(
      ({ selector }) => !selector.includes(":has(") && dialog?.matches(selector)
    );
    expect(dialogRule).toBeDefined();
    expect(dialogRule?.zIndex).toBe(LAYERS.blockingDialog);
    expect(dialogRule?.zIndex).toBeGreaterThan(LAYERS.overlay);
    // Its backdrop is lifted with it.
    const backdrop = dialog?.parentElement?.querySelector(":scope > .cogs-modal-backdrop");
    const backdropRule = cssRulesFor(BLOCKING_DIALOG_CLASS).find(({ selector }) =>
      backdrop?.matches(selector)
    );
    expect(backdropRule?.zIndex).toBe(LAYERS.blockingDialog);

    const steps = screen.getByRole("list", { name: "Loading steps" }).querySelectorAll("li");
    expect(steps[2]).toHaveTextContent(WAITING_FOR_CHOICE_LABEL);
    expect(steps[2]).toHaveAttribute("data-step-status", "waiting");
    expect(steps[2].querySelector(".animate-spin")).toBeNull();
    expect(document.querySelectorAll('[aria-busy="true"] .animate-spin')).toHaveLength(0);
  });
});
