import fs from "node:fs";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const SCRIPT = fs.readFileSync(path.resolve(process.cwd(), "public/boot-watchdog.js"), "utf8");

// The watchdog is a plain script that runs on load and registers window listeners, so each test
// runs it again on a fresh window and keeps the listeners it added so they can be removed.
const added: Array<[string, EventListenerOrEventListenerObject, boolean | undefined]> = [];
const realAdd = window.addEventListener.bind(window);

type WatchdogGlobals = { __APP_BOOTED__?: boolean; __markAppBooted?: () => void };

function loadWatchdog() {
  new Function(SCRIPT)();
}

function failingElement(tag: "script" | "img" | "link", attrs: Record<string, string> = {}) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    el.setAttribute(k, v);
  }
  document.body.appendChild(el);
  el.dispatchEvent(new Event("error"));
  return el;
}

describe("boot watchdog", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    document.body.innerHTML = '<div id="root"></div>';
    sessionStorage.clear();
    vi.spyOn(window, "addEventListener").mockImplementation((type, listener, options) => {
      added.push([
        type,
        listener,
        typeof options === "boolean" ? options : (options as AddEventListenerOptions)?.capture,
      ]);
      realAdd(type, listener, options);
    });
    // Block the first-failure auto reload: it would navigate the test window.
    sessionStorage.setItem("__blueprint_boot_reload_attempted__", "1");
    loadWatchdog();
  });

  afterEach(() => {
    for (const [type, listener, capture] of added.splice(0)) {
      window.removeEventListener(type, listener, capture);
    }
    vi.restoreAllMocks();
    vi.useRealTimers();
    document.body.innerHTML = "";
    const w = window as unknown as WatchdogGlobals;
    w.__APP_BOOTED__ = undefined;
    w.__markAppBooted = undefined;
  });

  it("shows an error message as text, never as HTML", () => {
    const payload = '<img src=x onerror="window.__xss = 1">';
    window.dispatchEvent(new ErrorEvent("error", { message: payload }));

    const root = document.getElementById("root") as HTMLElement;
    expect(root.querySelector("img")).toBeNull();
    expect(root.querySelector("p")?.textContent).toContain(payload);
    expect(root.querySelector("#__blueprint_reload_btn")).not.toBeNull();
  });

  it("caps the message length", () => {
    window.dispatchEvent(new ErrorEvent("error", { message: "x".repeat(1000) }));

    expect(document.querySelector("#root p")?.textContent?.length).toBeLessThanOrEqual(300);
  });

  it("shows the recovery panel when a script fails to load", () => {
    failingElement("script", { src: "/assets/index-abc.js" });

    expect(document.querySelector("#root p")?.textContent).toContain("/assets/index-abc.js");
  });

  it("shows the recovery panel when a stylesheet fails to load", () => {
    failingElement("link", { rel: "stylesheet", href: "/assets/index-abc.css" });

    expect(document.querySelector("#root p")?.textContent).toContain("/assets/index-abc.css");
  });

  it("ignores an image that fails to load", () => {
    failingElement("img", { src: "/logo.png" });

    expect(document.querySelector("#root p")).toBeNull();
  });

  it("does nothing once the app has booted", () => {
    (window as unknown as WatchdogGlobals).__markAppBooted?.();
    window.dispatchEvent(new ErrorEvent("error", { message: "late" }));
    failingElement("script", { src: "/late.js" });
    vi.advanceTimersByTime(60_000);

    expect(document.querySelector("#root p")).toBeNull();
  });

  it("shows the recovery panel after the boot timeout", () => {
    vi.advanceTimersByTime(20_000);

    expect(document.querySelector("#root p")?.textContent).toContain("Still loading after 20s");
  });
});
