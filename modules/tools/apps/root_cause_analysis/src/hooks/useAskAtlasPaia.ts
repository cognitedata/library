import { createContext, useCallback, useContext, useState } from "react";

import { useHostAppApi } from "@/hooks/useHostAppApi";
import {
	type OpenAskAtlasPaiaParams,
	openAskAtlasPaia,
} from "@/services/openAskAtlasPaia";

const defaultDependencies = {
	useHostAppApi,
	openAskAtlas: openAskAtlasPaia,
};

export type AskAtlasPaiaContextType = typeof defaultDependencies;

export const AskAtlasPaiaContext =
	createContext<AskAtlasPaiaContextType>(defaultDependencies);

export interface UseAskAtlasPaiaResult {
	canAskAtlas: boolean;
	isOpening: boolean;
	error: Error | null;
	openAskAtlas: (params: OpenAskAtlasPaiaParams) => Promise<void>;
	clearError: () => void;
}

export function useAskAtlasPaia(
	overrides?: Partial<AskAtlasPaiaContextType>
): UseAskAtlasPaiaResult {
	const contextDeps = useContext(AskAtlasPaiaContext);
	const { useHostAppApi: useHostApi, openAskAtlas } = {
		...contextDeps,
		...overrides,
	};
	const api = useHostApi();
	const [isOpening, setIsOpening] = useState(false);
	const [error, setError] = useState<Error | null>(null);

	const handleOpenAskAtlas = useCallback(
		async (params: OpenAskAtlasPaiaParams) => {
			if (!api) {
				const unavailableError = new Error(
					"Ask Atlas is only available when this app is running inside Fusion."
				);
				setError(unavailableError);
				throw unavailableError;
			}

			setIsOpening(true);
			setError(null);

			try {
				await openAskAtlas(api, params);
			} catch (err: unknown) {
				const nextError = err instanceof Error ? err : new Error(String(err));
				setError(nextError);
				throw nextError;
			} finally {
				setIsOpening(false);
			}
		},
		[api, openAskAtlas]
	);

	const clearError = useCallback(() => {
		setError(null);
	}, []);

	return {
		canAskAtlas: api !== null,
		isOpening,
		error,
		openAskAtlas: handleOpenAskAtlas,
		clearError,
	};
}
