/**
 * Config context for Work Order Classifier.
 * Holds ConfigData, loads from localStorage (and optionally CDF), saves to both.
 */

import { useCogniteSdk } from "@cognite/app-sdk/react";
import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import {
	createContext,
	type ReactNode,
	useCallback,
	useContext,
	useEffect,
	useMemo,
	useRef,
	useState,
} from "react";
import { getAppConfig } from "@/app-config/runtime";
import { loadConfigFromCdf } from "../services/configService";
import type { ConfigData } from "../types";
import { configFromDict } from "../types";
import {
	isDefaultConfig,
	loadConfigFromStorage,
	saveConfigToStorage,
} from "./configStorage";

export type ConfigContextValue = {
	config: ConfigData;
	setConfig: (next: ConfigData | ((prev: ConfigData) => ConfigData)) => void;
	loadFromStorage: () => void;
	saveToStorage: (data: ConfigData) => void;
	isLoaded: boolean;
};

const ConfigContext = createContext<ConfigContextValue | undefined>(undefined);

export function ConfigProvider({ children }: { children: ReactNode }) {
	const sdk = useCogniteSdk();
	const [config, setConfigState] = useState<ConfigData>(() =>
		loadConfigFromStorage()
	);
	const [isLoaded, setIsLoaded] = useState(false);
	const [loadNotice, setLoadNotice] = useState<string | null>(null);
	const initialLoadDone = useRef(false);
	const hasAutoLoaded = useRef(false);

	const loadFromStorage = useCallback(() => {
		const loaded = loadConfigFromStorage();
		setConfigState(loaded);
		setIsLoaded(true);
		initialLoadDone.current = true;
	}, []);

	const saveToStorage = useCallback((data: ConfigData) => {
		setLoadNotice(null);
		setConfigState(saveConfigToStorage(data));
	}, []);

	const setConfig = useCallback(
		(next: ConfigData | ((prev: ConfigData) => ConfigData)) => {
			setLoadNotice(null);
			setConfigState((prev) => {
				const nextConfig = typeof next === "function" ? next(prev) : next;
				return saveConfigToStorage(nextConfig);
			});
		},
		[]
	);

	if (!initialLoadDone.current) {
		initialLoadDone.current = true;
		loadFromStorage();
	}

	// Auto-load from CDF on startup; fall back to sample config if no CDF file exists.
	useEffect(() => {
		if (hasAutoLoaded.current || !sdk) return;
		// Only auto-load when localStorage still holds the empty default config.
		if (!isDefaultConfig(config)) {
			hasAutoLoaded.current = true;
			return;
		}
		hasAutoLoaded.current = true;
		let isCurrent = true;

		const fallbackToSample = () => {
			if (!isCurrent) return;
			const sample = configFromDict(getAppConfig().sampleConfig);
			setConfigState(saveConfigToStorage(sample));
		};

		loadConfigFromCdf(sdk)
			.then((loaded) => {
				if (!isCurrent) return;
				if (loaded) {
					setConfigState(saveConfigToStorage(loaded));
				} else {
					fallbackToSample();
				}
			})
			.catch(() => {
				if (!isCurrent) return;
				// A failed read is not "no saved file". Keep the in-memory default and
				// do not persist the sample, so a later CDF save cannot overwrite real settings.
				setLoadNotice(
					"Couldn't load your saved settings from Cognite. Empty default settings are still in place. The sample configuration was not applied."
				);
			});

		return () => {
			isCurrent = false;
		};
	}, [sdk, config]);

	const ctxValue = useMemo(
		() => ({
			config,
			setConfig,
			loadFromStorage,
			saveToStorage,
			isLoaded: isLoaded || initialLoadDone.current,
		}),
		[config, setConfig, loadFromStorage, saveToStorage, isLoaded]
	);

	return (
		<ConfigContext.Provider value={ctxValue}>
			{loadNotice ? (
				<Alert variant="warning" aria-live="polite">
					<AlertTitle>Couldn't load saved settings</AlertTitle>
					<AlertDescription>{loadNotice}</AlertDescription>
				</Alert>
			) : null}
			{children}
		</ConfigContext.Provider>
	);
}

/** Supplies a fixed config value. Tests use this instead of mocking the module. */
export function ConfigStateProvider({
	children,
	value,
}: {
	children: ReactNode;
	value: ConfigContextValue;
}) {
	return (
		<ConfigContext.Provider value={value}>{children}</ConfigContext.Provider>
	);
}

export function useConfig(): ConfigContextValue {
	const ctx = useContext(ConfigContext);
	if (ctx === undefined) {
		throw new Error("useConfig must be used within ConfigProvider");
	}
	return ctx;
}
