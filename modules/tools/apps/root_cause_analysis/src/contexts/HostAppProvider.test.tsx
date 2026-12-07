import type { HostAppAPI } from "@cognite/app-sdk";
import { render, screen } from "@testing-library/react";
import { useContext } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockUseHostApp = vi.fn<() => HostAppAPI | null>();
const mockUnregisterRcaAgentServer =
	vi.fn<(api: HostAppAPI) => Promise<void>>();

// HostAppProvider imports useHostApp directly without a DI context.
vi.mock("@/hooks/useHostApp", () => ({
	useHostApp: () => mockUseHostApp(),
}));

// HostAppProvider calls unregisterRcaAgentServer directly on unmount.
vi.mock("@/services/registerRcaAgentServer", () => ({
	unregisterRcaAgentServer: (api: HostAppAPI) =>
		mockUnregisterRcaAgentServer(api),
}));

import { HostAppProvider } from "@/contexts/HostAppProvider";
import { HostAppContext } from "@/contexts/hostAppContext";

function ContextConsumer() {
	const api = useContext(HostAppContext);
	return <span>{api ? "connected" : "disconnected"}</span>;
}

describe(HostAppProvider.name, () => {
	beforeEach(() => {
		mockUseHostApp.mockReset();
		mockUnregisterRcaAgentServer.mockReset();
	});

	it("provides null and skips unregister on unmount when host API is unavailable", () => {
		mockUseHostApp.mockReturnValue(null);

		const { unmount } = render(
			<HostAppProvider>
				<ContextConsumer />
			</HostAppProvider>
		);

		expect(screen.getByText("disconnected")).toBeInTheDocument();
		unmount();
		expect(mockUnregisterRcaAgentServer).not.toHaveBeenCalled();
	});

	it("provides the host API and unregisters the agent server on unmount", () => {
		const fakeApi = {} as HostAppAPI;
		mockUseHostApp.mockReturnValue(fakeApi);
		mockUnregisterRcaAgentServer.mockResolvedValue(undefined);

		const { unmount } = render(
			<HostAppProvider>
				<ContextConsumer />
			</HostAppProvider>
		);

		expect(screen.getByText("connected")).toBeInTheDocument();
		unmount();
		expect(mockUnregisterRcaAgentServer).toHaveBeenCalledWith(fakeApi);
	});
});
