import { describe, expect, it, vi } from "vitest";
import {
  isRuleScopeEditorAvailable,
  registerRuleScopeEditor,
  requestRuleScopeEdit,
  withExplicitAssignmentEdit,
} from "./rule-scope-bridge";

describe("rule scope bridge", () => {
  it("passes edits to the registered drawer and reports when there is none", () => {
    expect(isRuleScopeEditorAvailable()).toBe(false);
    expect(requestRuleScopeEdit({ groupId: "g", tags: ["a"] })).toBe(false);

    const handler = vi.fn(() => true);
    const unregister = registerRuleScopeEditor(handler);
    expect(isRuleScopeEditorAvailable()).toBe(true);
    expect(requestRuleScopeEdit({ groupId: "g", tags: ["a"] })).toBe(true);
    expect(handler).toHaveBeenCalledWith({ groupId: "g", tags: ["a"] });

    unregister();
    expect(isRuleScopeEditorAvailable()).toBe(false);
  });

  it("does not let an old drawer unregister a newer one", () => {
    const first = registerRuleScopeEditor(() => true);
    const second = registerRuleScopeEditor(() => true);
    first();
    expect(isRuleScopeEditorAvailable()).toBe(true);
    second();
    expect(isRuleScopeEditorAvailable()).toBe(false);
  });

  it("adds and removes explicit assignments without duplicates or empty entries", () => {
    expect(
      withExplicitAssignmentEdit(
        { a: ["g"], b: ["g", "x"], c: ["x"] },
        { groupId: "g", removeExplicit: ["a", "b"], addExplicit: ["c", "d", "d"] }
      )
    ).toEqual({ b: ["x"], c: ["x", "g"], d: ["g"] });
  });
});
