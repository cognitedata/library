import { makeBlueprintDefinition } from "@/test-utils/factories";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import { describe, expect, it, vi } from "vitest";

import { useCanEditBlueprint } from "./useCanEditBlueprint";

// Consumed via direct hook import; stubbed to test permission combinations with mock roles.
vi.mock("./useAppRole", () => ({
  useAppRole: vi.fn(),
}));

import { useAppRole } from "./useAppRole";

describe("useCanEditBlueprint", () => {
  const blueprint = makeBlueprintDefinition();

  it("returns false when app role cannot edit", () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });

    const { result } = renderHookWithProviders(() => useCanEditBlueprint(blueprint), {
      blueprintService: {
        getAccessRights: () => "WRITE",
      } as never,
    });

    expect(result.current).toBe(false);
  });

  it("returns false when blueprint access is not WRITE", () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "editor",
      canEdit: true,
      canAdminister: false,
    });

    const { result } = renderHookWithProviders(() => useCanEditBlueprint(blueprint), {
      blueprintService: {
        getAccessRights: () => "READ",
      } as never,
    });

    expect(result.current).toBe(false);
  });

  it("returns true when editor has WRITE access", () => {
    vi.mocked(useAppRole).mockReturnValue({
      role: "editor",
      canEdit: true,
      canAdminister: false,
    });

    const { result } = renderHookWithProviders(() => useCanEditBlueprint(blueprint), {
      blueprintService: {
        getAccessRights: () => "WRITE",
      } as never,
    });

    expect(result.current).toBe(true);
  });
});
