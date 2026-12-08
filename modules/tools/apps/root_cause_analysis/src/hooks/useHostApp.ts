import { connectToHostApp, type HostAppAPI } from "@cognite/app-sdk";
import { createContext, useContext, useEffect, useState } from "react";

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
	const [api, setApi] = useState<HostAppAPI | null>(null);

	useEffect(() => {
		let cancelled = false;

		connect({ applicationName: HOST_APPLICATION_NAME })
			.then(({ api: resolvedApi }) => {
				if (!cancelled) {
					setApi(() => resolvedApi);
				}
			})
			.catch(() => {
				if (!cancelled) {
					setApi(null);
				}
			});

		return () => {
			cancelled = true;
		};
	}, [connect]);

	return api;
}
