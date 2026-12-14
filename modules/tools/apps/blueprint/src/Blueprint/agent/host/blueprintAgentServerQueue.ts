import { createLogger } from "@/utils/logger";
import { type HostAppAPI, registerAgentServer } from "@cognite/app-sdk";

const log = createLogger("blueprint-agent-server");

type AgentServer = Parameters<typeof registerAgentServer>[1];

/**
 * Register/unregister calls share one URI, so they run strictly in order: a StrictMode
 * remount or a fast blueprint switch must end with the latest call applied.
 */
let queue: Promise<void> = Promise.resolve();

function enqueue(description: string, operation: () => Promise<unknown>): Promise<void> {
  queue = queue.then(operation).then(
    () => undefined,
    (error: unknown) => log.warn(`Could not ${description}`, error)
  );
  return queue;
}

export function resetBlueprintAgentServerQueue(): void {
  queue = Promise.resolve();
}

export function enqueueRegisterAgentServer(api: HostAppAPI, server: AgentServer): Promise<void> {
  return enqueue("register the blueprint agent server", () => registerAgentServer(api, server));
}

export function enqueueUnregisterAgentServer(api: HostAppAPI, uri: string): Promise<void> {
  return enqueue("unregister the blueprint agent server", () => api.unregisterAgentServer(uri));
}
