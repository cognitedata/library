/**
 * Context that surfaces the AI agent lookup status to the UI.
 * AgentBootstrap (App.tsx) writes into this; AgentSection reads from it.
 */

import {
	createContext,
	type ReactNode,
	useCallback,
	useContext,
	useState,
} from "react";

type AgentBootstrapStatus = "idle" | "checking" | "exists" | "error";

export interface AgentBootstrapState {
	status: AgentBootstrapStatus;
	/** Human-readable description of the last bootstrap event. */
	message: string;
	timestamp: Date | null;
	agentExternalId: string | null;
}

interface AgentBootstrapContextValue extends AgentBootstrapState {
	update: (patch: Partial<AgentBootstrapState>) => void;
	/** Incremented to signal AgentBootstrap to retry. */
	retryToken: number;
	retry: () => void;
}

const AgentBootstrapContext = createContext<AgentBootstrapContextValue | null>(
	null
);

export function AgentBootstrapProvider({ children }: { children: ReactNode }) {
	const [state, setState] = useState<AgentBootstrapState>({
		status: "idle",
		message: "",
		timestamp: null,
		agentExternalId: null,
	});
	const [retryToken, setRetryToken] = useState(0);

	const update = useCallback((patch: Partial<AgentBootstrapState>) => {
		setState((prev) => ({ ...prev, ...patch }));
	}, []);

	const retry = useCallback(() => {
		setState((prev) => ({ ...prev, status: "idle" }));
		setRetryToken((t) => t + 1);
	}, []);

	return (
		<AgentBootstrapContext.Provider
			value={{ ...state, update, retryToken, retry }}
		>
			{children}
		</AgentBootstrapContext.Provider>
	);
}

export function useAgentBootstrapStatus(): AgentBootstrapContextValue {
	const ctx = useContext(AgentBootstrapContext);
	if (!ctx) {
		throw new Error(
			"useAgentBootstrapStatus must be used within AgentBootstrapProvider"
		);
	}
	return ctx;
}
