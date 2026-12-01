/**
 * Test wrapper that provides ServiceContext with a mock container.
 *
 * Module mocks that stay:
 * - `@cognite/app-sdk/react` — the CDF SDK comes from the host shell, not an app provider.
 * - Aura, Radix, framer-motion, and `@/components/ui` — third-party render boundaries.
 * App config and services are injected through ConfigStateProvider and ServiceProvider.
 */

import type { ReactNode } from "react";
import {
	type ConfigContextValue,
	ConfigStateProvider,
} from "../../contexts/ConfigContext";
import { ServiceProvider } from "../../contexts/ServiceContext";
import type { ServiceContainer } from "../../services/interfaces";

export function createTestWrapper(
	container: ServiceContainer,
	config?: ConfigContextValue
) {
	return function TestWrapper({ children }: { children: ReactNode }) {
		const services = (
			<ServiceProvider container={container}>{children}</ServiceProvider>
		);
		if (!config) return services;
		return <ConfigStateProvider value={config}>{services}</ConfigStateProvider>;
	};
}
