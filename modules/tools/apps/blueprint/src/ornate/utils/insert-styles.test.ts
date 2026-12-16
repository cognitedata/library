import { afterEach, describe, expect, it } from "vitest";

import { createStyle, insertStyles } from "./insert-styles";

describe("insertStyles", () => {
  afterEach(() => {
    document.head.innerHTML = "";
  });

  it("writes css text onto a new style element", () => {
    insertStyles(".foo { color: red; }", { id: "test-style" });
    const styleEl = document.head.querySelector("style");
    expect(styleEl?.textContent).toBe(".foo { color: red; }");
  });

  it("createStyle appends a style element to document head", () => {
    const el = createStyle("orphan-style");
    expect(document.head.contains(el)).toBe(true);
    expect(el.getAttribute("type")).toBe("text/css");
  });
});
