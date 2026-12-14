import type { HostAppAPI } from "@cognite/app-sdk";
import { vi } from "vitest";

/**
 * Fusion host API with every method stubbed; pass the ones a test controls. It is callable like the
 * real API (a comlink proxy), so code that hands it to a React state setter fails in tests too.
 */
export function createFakeHostAppApi(overrides: Partial<HostAppAPI> = {}): HostAppAPI {
  return Object.assign(vi.fn(), {
    getProject: vi.fn(async () => "test-project"),
    getBaseUrl: vi.fn(async () => "https://api.example.com"),
    getAccessToken: vi.fn(async () => "token"),
    getAppId: vi.fn(async () => "blueprint"),
    syncInternalState: vi.fn(async () => true),
    navigateInternal: vi.fn(async () => true),
    navigateExternal: vi.fn(async () => true),
    registerAgentServer: vi.fn(async () => undefined),
    unregisterAgentServer: vi.fn(async () => undefined),
    sendAgentLayoutMode: vi.fn(async () => undefined),
    sendAgentTheme: vi.fn(async () => undefined),
    setActiveAgent: vi.fn(async () => undefined),
    setHideShell: vi.fn(async () => undefined),
    sendAgentMessage: vi.fn(async () => undefined),
    ...overrides,
  });
}
