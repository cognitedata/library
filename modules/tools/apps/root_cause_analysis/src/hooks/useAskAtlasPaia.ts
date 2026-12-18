import { useMutation } from "@tanstack/react-query";
import { createContext, useCallback, useContext } from "react";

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

export function useAskAtlasPaia(): UseAskAtlasPaiaResult {
	const { useHostAppApi: useHostApi, openAskAtlas } =
		useContext(AskAtlasPaiaContext);
	const api = useHostApi();

	const { mutateAsync, reset, isPending, error } = useMutation<
		void,
		Error,
		OpenAskAtlasPaiaParams
	>({
		mutationFn: async (params) => {
			if (!api) {
				throw new Error(
					"Ask Atlas is only available when this app is running inside Fusion."
				);
			}

			try {
				await openAskAtlas(api, params);
			} catch (err: unknown) {
				throw err instanceof Error ? err : new Error(String(err));
			}
		},
	});

	const handleOpenAskAtlas = useCallback(
		(params: OpenAskAtlasPaiaParams) => mutateAsync(params),
		[mutateAsync]
	);

	const clearError = useCallback(() => {
		reset();
	}, [reset]);

	return {
		canAskAtlas: api !== null,
		isOpening: isPending,
		error,
		openAskAtlas: handleOpenAskAtlas,
		clearError,
	};
}
