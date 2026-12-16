import { render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

type Handlers = {
  onMount: (instance: unknown) => void;
  onHidden: (instance: unknown) => void;
  onDestroy: (instance: unknown) => void;
};

const captured: { props: Handlers | null } = { props: null };

// Underlying third-party component stubbed to capture lifecycle props passed by the adapter.
vi.mock("@cognite/cogs-real", () => ({
  Dropdown: (props: Handlers) => {
    captured.props = props;
    return null;
  },
}));

const { Dropdown } = await import("./legacy-dropdown");

function createInstance() {
  let rect = { left: 10, top: 20, width: 30, height: 40 };
  const update = vi.fn();
  const instance = {
    reference: { getBoundingClientRect: () => rect },
    popperInstance: { update },
  };
  return {
    instance,
    update,
    moveReference: (left: number) => {
      rect = { ...rect, left };
    },
  };
}

describe("legacy Dropdown", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
    captured.props = null;
  });

  it("re-anchors the popup when the reference moves while open", () => {
    render(
      <Dropdown content="x">
        <button type="button">btn</button>
      </Dropdown>
    );
    const { instance, update, moveReference } = createInstance();

    captured.props?.onMount(instance);
    vi.advanceTimersToNextFrame();
    expect(update).not.toHaveBeenCalled();

    moveReference(200);
    vi.advanceTimersToNextFrame();
    expect(update).toHaveBeenCalledTimes(1);

    vi.advanceTimersToNextFrame();
    expect(update).toHaveBeenCalledTimes(1);
  });

  it("stops following once hidden", () => {
    render(
      <Dropdown content="x">
        <button type="button">btn</button>
      </Dropdown>
    );
    const { instance, update, moveReference } = createInstance();

    captured.props?.onMount(instance);
    captured.props?.onHidden(instance);
    moveReference(200);
    vi.advanceTimersToNextFrame();

    expect(update).not.toHaveBeenCalled();
  });

  it("stops following when destroyed", () => {
    render(
      <Dropdown content="x">
        <button type="button">btn</button>
      </Dropdown>
    );
    const { instance, update, moveReference } = createInstance();

    captured.props?.onMount(instance);
    captured.props?.onDestroy(instance);
    moveReference(200);
    vi.advanceTimersToNextFrame();

    expect(update).not.toHaveBeenCalled();
  });

  it("still calls the caller's onMount, onHidden and onDestroy", () => {
    const onMount = vi.fn();
    const onHidden = vi.fn();
    const onDestroy = vi.fn();
    render(
      <Dropdown content="x" onMount={onMount} onHidden={onHidden} onDestroy={onDestroy}>
        <button type="button">btn</button>
      </Dropdown>
    );
    const { instance } = createInstance();

    captured.props?.onMount(instance);
    captured.props?.onHidden(instance);
    captured.props?.onDestroy(instance);

    expect(onMount).toHaveBeenCalledWith(instance);
    expect(onHidden).toHaveBeenCalledWith(instance);
    expect(onDestroy).toHaveBeenCalledWith(instance);
  });
});
