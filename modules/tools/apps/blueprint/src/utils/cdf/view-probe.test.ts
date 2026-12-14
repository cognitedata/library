import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createViewProbe } from "./view-probe";

const VIEW = { space: "sp_test", externalId: "Thing", version: "v2" };

function clientAnswering(...answers: Array<() => Promise<unknown>>) {
  const client = createMockCogniteClient();
  const retrieve = vi.mocked(client.views.retrieve);
  for (const answer of answers) retrieve.mockImplementationOnce(answer as never);
  return { client, retrieve };
}

const found = async () => ({ items: [{ ...VIEW }] });
const failWith = (status: number) => async () => {
  throw Object.assign(new Error(`status ${status}`), { status });
};

afterEach(() => {
  vi.useRealTimers();
});

describe("createViewProbe", () => {
  it("asks for exactly space, externalId and version, once per client", async () => {
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const { client, retrieve } = clientAnswering(found);

    expect(await isDeployed(client)).toBe(true);
    expect(await isDeployed(client)).toBe(true);
    expect(retrieve).toHaveBeenCalledTimes(1);
    expect(retrieve.mock.calls[0][0]).toStrictEqual([VIEW]);
  });

  it("shares one request between callers that ask at the same time", async () => {
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const { client, retrieve } = clientAnswering(found);

    expect(await Promise.all([isDeployed(client), isDeployed(client)])).toEqual([true, true]);
    expect(retrieve).toHaveBeenCalledTimes(1);
  });

  it("keeps an answer per client", async () => {
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const first = clientAnswering(found);
    const second = clientAnswering(async () => ({ items: [] }));

    expect(await isDeployed(first.client)).toBe(true);
    expect(await isDeployed(second.client)).toBe(false);
  });

  it("does not count another version of the view as deployed", async () => {
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const { client } = clientAnswering(async () => ({ items: [{ ...VIEW, version: "v1" }] }));

    expect(await isDeployed(client)).toBe(false);
  });

  it.each([
    ["an empty answer", async () => ({ items: [] })],
    ["a 404", failWith(404)],
  ])("remembers %s as not deployed", async (_name, answer) => {
    vi.useFakeTimers();
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const { client, retrieve } = clientAnswering(answer, found);

    expect(await isDeployed(client)).toBe(false);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(await isDeployed(client)).toBe(false);
    expect(retrieve).toHaveBeenCalledTimes(1);
  });

  it("treats any other failure as not deployed only until the retry delay has passed", async () => {
    vi.useFakeTimers();
    const isDeployed = createViewProbe(VIEW, { label: "test", retryAfterFailureMs: 1000 });
    const { client, retrieve } = clientAnswering(failWith(403), found);

    expect(await isDeployed(client)).toBe(false);
    expect(await isDeployed(client)).toBe(false);
    expect(retrieve).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1001);
    expect(await isDeployed(client)).toBe(true);
    expect(await isDeployed(client)).toBe(true);
    expect(retrieve).toHaveBeenCalledTimes(2);
  });

  it("retries a throttled read through the DMS leaf retry when asked to", async () => {
    vi.useFakeTimers();
    const isDeployed = createViewProbe(VIEW, {
      label: "test",
      retryAfterFailureMs: 1000,
      leafRetry: true,
    });
    const { client, retrieve } = clientAnswering(failWith(429), found);

    const answer = isDeployed(client as CogniteClient);
    await vi.runAllTimersAsync();
    expect(await answer).toBe(true);
    expect(retrieve).toHaveBeenCalledTimes(2);
  });
});
