import {
  enqueueRegisterAgentServer,
  enqueueUnregisterAgentServer,
  resetBlueprintAgentServerQueue,
} from "@/Blueprint/agent/host/blueprintAgentServerQueue";
import { createFakeHostAppApi } from "@/test-utils/hostAppApi";
import { createAgentServer } from "@cognite/app-sdk";
import { afterEach, describe, expect, it, vi } from "vitest";

const URI = "blueprint://blueprint";
const server = createAgentServer({ uri: URI, actions: [], resources: [] });

function deferred() {
  let resolve: () => void = () => {};
  let reject: (error: Error) => void = () => {};
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe("blueprint agent server queue", () => {
  afterEach(() => {
    resetBlueprintAgentServerQueue();
    vi.restoreAllMocks();
  });

  it("runs host calls one at a time in the order they were queued", async () => {
    const order: string[] = [];
    const registration = deferred();
    const api = createFakeHostAppApi({
      registerAgentServer: vi.fn(() => {
        order.push("register");
        return registration.promise;
      }),
      unregisterAgentServer: vi.fn(async () => {
        order.push("unregister");
      }),
    });

    void enqueueRegisterAgentServer(api, server);
    const unregistered = enqueueUnregisterAgentServer(api, URI);
    await vi.waitFor(() => expect(order).toEqual(["register"]));

    registration.resolve();
    await unregistered;

    expect(order).toEqual(["register", "unregister"]);
    expect(api.unregisterAgentServer).toHaveBeenCalledWith(URI);
  });

  it("hands the host a handle for the queued server", async () => {
    const api = createFakeHostAppApi();

    await enqueueRegisterAgentServer(api, server);

    const [handle] = vi.mocked(api.registerAgentServer).mock.calls[0];
    await expect(handle.getUri()).resolves.toBe(URI);
  });

  it("logs a failed call and still runs the next one", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const api = createFakeHostAppApi({
      registerAgentServer: vi.fn(async () => {
        throw new Error("host refused");
      }),
    });

    await expect(enqueueRegisterAgentServer(api, server)).resolves.toBeUndefined();
    await enqueueUnregisterAgentServer(api, URI);

    expect(warn).toHaveBeenCalledWith(
      expect.any(String),
      "Could not register the blueprint agent server",
      expect.objectContaining({ message: "host refused" })
    );
    expect(api.unregisterAgentServer).toHaveBeenCalledWith(URI);
  });
});
