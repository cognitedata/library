import { renderHook } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { useTranslation } from "./useTranslation";

describe("useTranslation", () => {
  it("returns reference value from t()", () => {
    const { result } = renderHook(() => useTranslation("en"));
    expect(result.current.t("key", "Hello")).toBe("Hello");
  });
});
