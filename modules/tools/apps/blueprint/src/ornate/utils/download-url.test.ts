import { afterEach, describe, expect, it, vi } from "vitest";

import { downloadURL } from "./download-url";

describe("downloadURL", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("creates a temporary anchor, clicks it, and removes it", () => {
    const click = vi.fn();
    const remove = vi.fn();
    const setAttribute = vi.fn();
    const anchor = {
      href: "",
      download: "",
      click,
      remove,
      setAttribute,
    } as unknown as HTMLAnchorElement;

    const createElement = vi.spyOn(document, "createElement").mockReturnValue(anchor);
    const appendChild = vi.spyOn(document.body, "appendChild").mockImplementation(() => anchor);

    downloadURL("data:text/plain,hello", "hello.txt");

    expect(createElement).toHaveBeenCalledWith("a");
    expect(anchor.href).toBe("data:text/plain,hello");
    expect(anchor.download).toBe("hello.txt");
    expect(appendChild).toHaveBeenCalledWith(anchor);
    expect(setAttribute).toHaveBeenCalledWith("style", "display: none");
    expect(click).toHaveBeenCalled();
    expect(remove).toHaveBeenCalled();
  });
});
