import { makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { DuplicateBlueprintModal } from "./DuplicateBlueprintModal";

describe("DuplicateBlueprintModal", () => {
  const render = (onDuplicate = vi.fn()) =>
    renderWithProviders(
      <DuplicateBlueprintModal
        source={makeBlueprintReference({
          externalId: "bp-1",
          name: "Plant A",
          visibility: "PUBLIC",
        })}
        ownerEmail="me@test.com"
        isDuplicating={false}
        onCancel={vi.fn()}
        onDuplicate={onDuplicate}
      />,
      { mockClient: createMockCogniteClient() }
    );

  it("defaults to 'Copy of …', private and nobody else", async () => {
    const onDuplicate = vi.fn();
    render(onDuplicate);
    expect(screen.getByLabelText("Name")).toHaveValue("Copy of Plant A");
    expect(screen.getByRole("button", { name: "Private" })).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: "Duplicate" }));
    expect(onDuplicate).toHaveBeenCalledWith({
      name: "Copy of Plant A",
      visibility: "PRIVATE",
      accessRights: [],
    });
  });

  it("focuses the name with all of it selected", () => {
    render();
    const input = screen.getByLabelText("Name") as HTMLInputElement;
    expect(input).toHaveFocus();
    expect(input.selectionStart).toBe(0);
    expect(input.selectionEnd).toBe("Copy of Plant A".length);
  });

  it("submits on Enter when the name is valid", async () => {
    const onDuplicate = vi.fn();
    render(onDuplicate);
    await userEvent.type(screen.getByLabelText("Name"), "{Enter}");
    expect(onDuplicate).toHaveBeenCalledWith({
      name: "Copy of Plant A",
      visibility: "PRIVATE",
      accessRights: [],
    });
  });

  it("does not submit on Enter with an empty name", async () => {
    const onDuplicate = vi.fn();
    render(onDuplicate);
    await userEvent.clear(screen.getByLabelText("Name"));
    await userEvent.type(screen.getByLabelText("Name"), "{Enter}");
    expect(onDuplicate).not.toHaveBeenCalled();
  });

  it("needs a name", async () => {
    render();
    await userEvent.clear(screen.getByLabelText("Name"));
    expect(screen.getByRole("button", { name: "Duplicate" })).toBeDisabled();
  });
});
