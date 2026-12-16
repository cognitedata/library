import "@testing-library/jest-dom/vitest";
import { Storage as HappyDomStorage } from "happy-dom";
import { vi } from "vitest";
import { installTestAppConfig } from "./src/__mocks__/app-config";
import { createMockCogniteClient } from "./src/test-utils/mockClient";

installTestAppConfig();

// pdfjs-dist 6.2+ reads the global `Iterator`, which Node only provides from version 22.
if (typeof Iterator === "undefined") {
  Object.assign(globalThis, { Iterator: class Iterator {} });
}

// Node 25+ has its own `localStorage` and `sessionStorage` globals. Without --localstorage-file
// they are unusable and hide happy-dom's, so fall back to happy-dom's storage there.
for (const name of ["localStorage", "sessionStorage"] as const) {
  if (typeof globalThis[name]?.clear !== "function") {
    Object.defineProperty(globalThis, name, {
      value: new HappyDomStorage(),
      configurable: true,
      writable: true,
    });
  }
}

vi.mock("@cognite/app-sdk/react", () => ({
  CogniteSdkProvider: ({ children }: { children: React.ReactNode }) => children,
  useCogniteSdk: vi.fn(() => createMockCogniteClient()),
}));

// Browser APIs used by Konva, ornate canvas, and responsive layout components.
class ResizeObserverStub {
  observe = vi.fn();
  unobserve = vi.fn();
  disconnect = vi.fn();
}
vi.stubGlobal("ResizeObserver", ResizeObserverStub);

Object.defineProperty(window, "matchMedia", {
  writable: true,
  value: vi.fn().mockImplementation((query: string) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: vi.fn(),
    removeListener: vi.fn(),
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn(),
  })),
});

/** Minimal 2d context so Konva and pdf-to-image can initialize in happy-dom. */
const canvas2dStub = {
  fillRect: vi.fn(),
  clearRect: vi.fn(),
  getImageData: vi.fn(() => ({ data: new Uint8ClampedArray(4) })),
  putImageData: vi.fn(),
  createImageData: vi.fn(() => ({ data: new Uint8ClampedArray(4) })),
  setTransform: vi.fn(),
  drawImage: vi.fn(),
  save: vi.fn(),
  restore: vi.fn(),
  beginPath: vi.fn(),
  moveTo: vi.fn(),
  lineTo: vi.fn(),
  closePath: vi.fn(),
  stroke: vi.fn(),
  fill: vi.fn(),
  measureText: vi.fn(() => ({ width: 10 })),
  transform: vi.fn(),
  translate: vi.fn(),
  scale: vi.fn(),
  rotate: vi.fn(),
  arc: vi.fn(),
  fillText: vi.fn(),
  strokeText: vi.fn(),
  rect: vi.fn(),
  clip: vi.fn(),
  canvas: { width: 300, height: 150 },
  font: "10px sans-serif",
  fillStyle: "",
  strokeStyle: "",
  globalAlpha: 1,
  lineWidth: 1,
};

HTMLCanvasElement.prototype.getContext = vi.fn((contextId: string) => {
  if (contextId === "2d") return canvas2dStub as unknown as CanvasRenderingContext2D;
  return null;
}) as typeof HTMLCanvasElement.prototype.getContext;
