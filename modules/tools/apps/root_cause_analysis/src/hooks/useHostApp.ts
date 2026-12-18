import { connectToHostApp, type HostAppAPI } from "@cognite/app-sdk";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext } from "react";

const HOST_APPLICATION_NAME = "root-cause-analysis";

const defaultDependencies = {
	connectToHostApp,
};

export type HostAppContextType = typeof defaultDependencies;

export const HostAppContext =
	createContext<HostAppContextType>(defaultDependencies);

export function useHostApp(
	overrides?: Partial<HostAppContextType>
): HostAppAPI | null {
	const contextDeps = useContext(HostAppContext);
	const { connectToHostApp: connect } = { ...contextDeps, ...overrides };

	const query = useQuery<HostAppAPI | null>({
		queryKey: ["hostApp", HOST_APPLICATION_NAME],
		queryFn: async () => {
			try {
				const { api } = await connect({
					applicationName: HOST_APPLICATION_NAME,
				});
				return api;
			} catch {
				return null;
			}
		},
		staleTime: Number.POSITIVE_INFINITY,
		gcTime: Number.POSITIVE_INFINITY,
		retry: false,
	});

	return query.data ?? null;
}
