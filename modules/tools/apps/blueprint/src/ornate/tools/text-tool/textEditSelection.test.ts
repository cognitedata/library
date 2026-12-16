import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  applyTextEditForeColor,
  captureTextEditSelection,
  clearTextEditSelection,
} from "./textEditSelection";

describe("textEditSelection", () => {
  let host: HTMLDivElement;

  beforeEach(() => {
    host = document.createElement("div");
    host.className = "div-textbox";
    host.textContent = "Hello world";
    document.body.appendChild(host);
    document.execCommand = vi.fn().mockReturnValue(true);
  });

  afterEach(() => {
    document.body.innerHTML = "";
    clearTextEditSelection();
  });

  it("captureTextEditSelection stores range inside host", () => {
    const range = document.createRange();
    range.selectNodeContents(host);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    captureTextEditSelection();
    host.style.color = "";

    expect(applyTextEditForeColor("#ff0000")).toBe(true);
    expect(document.execCommand).toHaveBeenCalledWith("foreColor", false, "#ff0000");
  });

  it("applyTextEditForeColor returns false when host is missing", () => {
    document.body.innerHTML = "";
    expect(applyTextEditForeColor("#00ff00")).toBe(false);
  });

  it("applyTextEditForeColor sets host color for collapsed selection", () => {
    host.focus();
    const range = document.createRange();
    range.setStart(host.firstChild!, 0);
    range.collapse(true);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    expect(applyTextEditForeColor("#0000ff")).toBe(true);
    expect(host.style.color).toBe("#0000ff");
  });

  it("applyTextEditForeColor uses execCommand for non-collapsed selection", () => {
    host.focus();
    const range = document.createRange();
    range.selectNodeContents(host);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    expect(applyTextEditForeColor("#123456")).toBe(true);
    expect(document.execCommand).toHaveBeenCalledWith("foreColor", false, "#123456");
  });

  it("clearTextEditSelection resets stored range", () => {
    const range = document.createRange();
    range.selectNodeContents(host);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);
    captureTextEditSelection();
    clearTextEditSelection();
    range.collapse(true);
    sel.removeAllRanges();
    sel.addRange(range);
    expect(applyTextEditForeColor("#111111")).toBe(true);
  });

  it("captureTextEditSelection is a no-op before edit starts", () => {
    document.body.innerHTML = "";
    expect(() => captureTextEditSelection()).not.toThrow();
  });

  it("selectAll on empty text node sets host color without execCommand", () => {
    host.textContent = "";
    host.focus();
    const range = document.createRange();
    range.selectNodeContents(host);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    expect(applyTextEditForeColor("#abcdef")).toBe(true);
    expect(host.style.color).toBe("#abcdef");
    expect(document.execCommand).not.toHaveBeenCalledWith("foreColor", false, "#abcdef");
  });

  it("captureTextEditSelection ignores selection outside the text host", () => {
    const outside = document.createElement("p");
    outside.textContent = "outside";
    document.body.appendChild(outside);
    const range = document.createRange();
    range.selectNodeContents(outside);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    captureTextEditSelection();
    host.focus();
    sel.removeAllRanges();

    expect(applyTextEditForeColor("#222222")).toBe(true);
    expect(host.style.color).toBe("#222222");
  });

  it("captureTextEditSelection is a no-op when document has no selection", () => {
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    captureTextEditSelection();
    host.focus();
    expect(applyTextEditForeColor("#333333")).toBe(true);
    expect(host.style.color).toBe("#333333");
  });

  it("applyTextEditForeColor uses execCommand for nested child selection inside host", () => {
    const child = document.createElement("span");
    child.textContent = "nested";
    host.textContent = "";
    host.appendChild(child);
    host.focus();
    const range = document.createRange();
    range.selectNodeContents(child);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    expect(applyTextEditForeColor("#444444")).toBe(true);
    expect(document.execCommand).toHaveBeenCalledWith("foreColor", false, "#444444");
  });

  it("applyTextEditForeColor continues when styleWithCSS throws", () => {
    document.execCommand = vi
      .fn()
      .mockImplementationOnce(() => {
        throw new Error("styleWithCSS unsupported");
      })
      .mockImplementationOnce(() => true);
    host.focus();
    const range = document.createRange();
    range.selectNodeContents(host);
    const sel = document.getSelection()!;
    sel.removeAllRanges();
    sel.addRange(range);

    expect(applyTextEditForeColor("#555555")).toBe(true);
    expect(document.execCommand).toHaveBeenCalledWith("foreColor", false, "#555555");
  });
});
