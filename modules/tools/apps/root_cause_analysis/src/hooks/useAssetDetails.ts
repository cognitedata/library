import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext } from "react";

import { fetchAssetDetails } from "@/services/fetchAssetDetails";
import type { ResolvedAsset } from "@/types/asset";
import type { InstanceDirectRef } from "@/utils/cdfDirectRef";

const defaultDependencies = {
	useCogniteSdk,
	fetchAssetDetails,
};

export type AssetDetailsContextType = typeof defaultDependencies;

export const AssetDetailsContext =
	createContext<AssetDetailsContextType>(defaultDependencies);

export function useAssetDetails(ref: InstanceDirectRef | null) {
	const { useCogniteSdk: useSdk, fetchAssetDetails: fetchDetails } =
		useContext(AssetDetailsContext);
	const sdk = useSdk();

	return useQuery<ResolvedAsset, Error>({
		queryKey: ["asset-details", ref?.space, ref?.externalId],
		queryFn: async () => {
			if (!sdk) throw new Error("CogniteClient not available");
			if (!ref) throw new Error("Asset reference is required");
			return fetchDetails(sdk, ref);
		},
		enabled: Boolean(sdk && ref),
		staleTime: 60_000,
	});
}
