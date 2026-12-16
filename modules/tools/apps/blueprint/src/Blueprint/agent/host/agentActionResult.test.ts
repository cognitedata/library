import {
  errorResult,
  isAbortError,
  textResult,
  throwIfActionAborted,
  toolExecutionToAgentResult,
} from "@/Blueprint/agent/host/agentActionResult";
import { describe, expect, it } from "vitest";

function abortedSignal(): AbortSignal {
  const controller = new AbortController();
  controller.abort();
  return controller.signal;
}

/** A signal whose `aborted` flag only resolves asynchronously, as a bridged one does. */
function bridgedSignal(aborted: boolean): AbortSignal {
  const signal = new AbortController().signal;
  Object.defineProperty(signal, "aborted", { get: () => Promise.resolve(aborted) });
  return signal;
}

describe("throwIfActionAborted", () => {
  it("passes when there is no context or the signal is not aborted", async () => {
    await expect(throwIfActionAborted(undefined)).resolves.toBeUndefined();
    await expect(
      throwIfActionAborted({ abortSignal: new AbortController().signal })
    ).resolves.toBeUndefined();
    await expect(
      throwIfActionAborted({ abortSignal: Promise.resolve(bridgedSignal(false)) })
    ).resolves.toBeUndefined();
  });

  it("lets the action run when the host can't send its signal across the bridge", async () => {
    // Fusion rejects reading the AbortSignal ("Unserializable return value"); every app action
    // then failed with that error before doing anything.
    const unreadable = Promise.reject(new TypeError("Unserializable return value"));
    unreadable.catch(() => {});
    await expect(throwIfActionAborted({ abortSignal: unreadable })).resolves.toBeUndefined();
  });

  it("throws an AbortError for aborted plain, promised and bridged signals", async () => {
    for (const abortSignal of [
      abortedSignal(),
      Promise.resolve(abortedSignal()),
      Promise.resolve(bridgedSignal(true)),
    ]) {
      const error = await throwIfActionAborted({ abortSignal }).catch((e: unknown) => e);
      expect(isAbortError(error)).toBe(true);
    }
  });
});

describe("isAbortError", () => {
  it("only matches AbortError DOMExceptions", () => {
    expect(isAbortError(new DOMException("x", "AbortError"))).toBe(true);
    expect(isAbortError(new DOMException("x", "NotFoundError"))).toBe(false);
    expect(isAbortError(new Error("AbortError"))).toBe(false);
  });
});

describe("toolExecutionToAgentResult", () => {
  it("returns the tool text for successful results", () => {
    expect(toolExecutionToAgentResult({ ok: true, text: ' {"items":[]} ', data: [{}] })).toEqual(
      textResult('{"items":[]}')
    );
  });

  it("prefixes failures so the agent sees them as errors", () => {
    expect(toolExecutionToAgentResult({ ok: false, text: "Unknown rule group" })).toEqual(
      errorResult("Unknown rule group")
    );
    expect(errorResult("Unknown rule group")).toEqual({
      content: [{ type: "text", text: "Error: Unknown rule group" }],
    });
  });

  it("never returns empty content", () => {
    expect(toolExecutionToAgentResult({ ok: true, text: "" })).toEqual(textResult("Done."));
    expect(toolExecutionToAgentResult({ ok: false, text: " " })).toEqual(
      errorResult("The action failed.")
    );
  });
});
