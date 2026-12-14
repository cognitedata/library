import { makeUser } from "@/test-utils";
import { renderHookWithProviders } from "@/test-utils";
import { createMockCogniteClient } from "@/test-utils";
import { describe, expect, it } from "vitest";
import { useAppRole } from "./useAppRole";
import { useIsSuperUser } from "./useIsSuperUser";

describe("useAppRole", () => {
  it("defaults to viewer permissions", () => {
    const { result } = renderHookWithProviders(() => useAppRole(), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current).toEqual({
      role: "viewer",
      canEdit: false,
      canAdminister: false,
    });
  });

  it("grants edit for editor role", () => {
    const { result } = renderHookWithProviders(() => useAppRole(), {
      mockClient: createMockCogniteClient(),
      user: makeUser({ role: "editor" }),
    });
    expect(result.current.canEdit).toBe(true);
    expect(result.current.canAdminister).toBe(false);
  });

  it("grants administer for superuser role", () => {
    const { result } = renderHookWithProviders(() => useAppRole(), {
      mockClient: createMockCogniteClient(),
      user: makeUser({ role: "superuser" }),
    });
    expect(result.current.canEdit).toBe(true);
    expect(result.current.canAdminister).toBe(true);
  });
});

describe("useIsSuperUser", () => {
  it("is false for viewer", () => {
    const { result } = renderHookWithProviders(() => useIsSuperUser(), {
      mockClient: createMockCogniteClient(),
    });
    expect(result.current).toBe(false);
  });

  it("is true for superuser", () => {
    const { result } = renderHookWithProviders(() => useIsSuperUser(), {
      mockClient: createMockCogniteClient(),
      user: makeUser({ role: "superuser" }),
    });
    expect(result.current).toBe(true);
  });
});
