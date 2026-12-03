/**
 * Thin React adapter over ConfigSyncViewModel.
 */

import { useCallback, useRef, useSyncExternalStore } from "react";
import { useSDK } from "@/utils/react";
import { useServices } from "../contexts/ServiceContext";
import type { ConfigData } from "../types";
import { ConfigSyncViewModel } from "../viewmodels/ConfigSyncViewModel";
import { useConfig } from "./useConfig";

export type { CdfSyncStatus } from "../viewmodels/ConfigSyncViewModel";

export function useConfigSync() {
	const { sdk } = useSDK();
	const { config, setConfig } = useConfig();
	const { config: configService } = useServices();

	const configRef = useRef(config);
	configRef.current = config;

	const setConfigRef = useRef(setConfig);
	setConfigRef.current = setConfig;

	const vmRef = useRef<ConfigSyncViewModel | null>(null);
	if (!vmRef.current) {
		vmRef.current = new ConfigSyncViewModel(
			configService,
			() => configRef.current,
			(c: ConfigData) => setConfigRef.current(c)
		);
	}
	const vm = vmRef.current;

	const state = useSyncExternalStore(vm.subscribe, vm.getSnapshot);

	const syncToCdf = useCallback(async () => {
		if (!sdk) {
			vm.setError("Not signed in. Sign in to save config to Cognite.");
			return;
		}
		await vm.syncToCdf();
	}, [sdk, vm]);

	const loadFromCdf = useCallback(async () => {
		if (!sdk) {
			vm.setError("Not signed in. Sign in to load config from Cognite.");
			return;
		}
		await vm.loadFromCdf();
	}, [sdk, vm]);

	const resetConfig = useCallback(
		async (fallbackConfig: ConfigData) => {
			await vm.resetConfig(fallbackConfig);
		},
		[vm]
	);

	return { ...state, syncToCdf, loadFromCdf, resetConfig };
}
