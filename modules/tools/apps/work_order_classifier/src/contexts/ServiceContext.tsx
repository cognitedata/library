/**
 * React context providing the service container via dependency injection.
 * Accepts an optional `container` prop for testing overrides.
 */

import type { CogniteClient } from "@cognite/sdk";
import {
	createContext,
	type ReactNode,
	useContext,
	useMemo,
	useRef,
} from "react";
import { useSDK } from "@/utils/react";
import { createServiceContainer } from "../services/createServiceContainer";
import type { ServiceContainer } from "../services/interfaces";

const ServiceContext = createContext<ServiceContainer | null>(null);

export function ServiceProvider({
	children,
	container,
}: {
	children: ReactNode;
	container?: ServiceContainer;
}) {
	const { sdk } = useSDK();
	const sdkRef = useRef<CogniteClient | null>(sdk);
	sdkRef.current = sdk;

	const services = useMemo(
		() => container ?? createServiceContainer(() => sdkRef.current),
		[container]
	);

	return (
		<ServiceContext.Provider value={services}>
			{children}
		</ServiceContext.Provider>
	);
}

export function useServices(): ServiceContainer {
	const ctx = useContext(ServiceContext);
	if (!ctx) throw new Error("useServices must be used within ServiceProvider");
	return ctx;
}
