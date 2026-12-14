import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { Mock } from "vitest";
import { describe, expect, it, vi } from "vitest";

import { ImportSheetDialog, type ImportSheetDialogProps } from "./ImportSheetDialog";

function renderDialog(
  overrides: Partial<ImportSheetDialogProps> = {},
  handlers?: {
    onSheetChange?: Mock<(sheet: string) => void>;
    onContinue?: Mock<() => void>;
    onCancel?: Mock<() => void>;
  }
) {
  const file =
    overrides.file ??
    new File(["content"], "rules.xlsx", {
      type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
  const onSheetChange = handlers?.onSheetChange ?? vi.fn<(sheet: string) => void>();
  const onContinue = handlers?.onContinue ?? vi.fn<() => void>();
  const onCancel = handlers?.onCancel ?? vi.fn<() => void>();

  render(
    <ImportSheetDialog
      file={file}
      sheetNames={overrides.sheetNames ?? ["Sheet1", "Rules"]}
      selectedSheet={overrides.selectedSheet ?? "Sheet1"}
      schemaError={overrides.schemaError ?? null}
      actionLoading={overrides.actionLoading ?? false}
      onSheetChange={onSheetChange}
      onContinue={onContinue}
      onCancel={onCancel}
    />
  );

  return { onSheetChange, onContinue, onCancel, file };
}

describe("ImportSheetDialog", () => {
  it("calls onContinue when a sheet is selected and Continue is clicked", async () => {
    const user = userEvent.setup();
    const { onContinue, onSheetChange } = renderDialog();

    await user.selectOptions(screen.getByRole("combobox"), "Rules");
    expect(onSheetChange).toHaveBeenCalledWith("Rules");

    await user.click(screen.getByRole("button", { name: "Continue" }));
    expect(onContinue).toHaveBeenCalledTimes(1);
  });

  it("shows schema validation error when parent passes schemaError", () => {
    renderDialog({
      schemaError: "Missing required column: rule id",
    });

    expect(screen.getByText("Missing required column: rule id")).toBeInTheDocument();
  });

  it("renders with no sheet options when sheetNames is empty", async () => {
    const user = userEvent.setup();
    const { onContinue } = renderDialog({ sheetNames: [], selectedSheet: "" });

    expect(screen.getByRole("combobox")).toBeInTheDocument();
    expect(screen.queryByRole("option")).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Continue" }));
    expect(onContinue).toHaveBeenCalledTimes(1);
  });

  it("calls onCancel from Cancel and Back without calling onContinue", async () => {
    const user = userEvent.setup();
    const { onCancel, onContinue } = renderDialog();

    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalledTimes(1);
    expect(onContinue).not.toHaveBeenCalled();

    await user.click(screen.getByRole("button", { name: /Back to Rule Library/i }));
    expect(onCancel).toHaveBeenCalledTimes(2);
    expect(onContinue).not.toHaveBeenCalled();
  });

  it("displays the uploaded file name", () => {
    const file = new File(["data"], "rules-import.xlsx");
    renderDialog({ file });

    expect(screen.getByText(/rules-import\.xlsx/)).toBeInTheDocument();
  });

  it("shows loading state on Continue while actionLoading is true", () => {
    renderDialog({ actionLoading: true });

    expect(screen.getByRole("button", { name: "Continue" })).toHaveAttribute("aria-busy", "true");
  });
});
