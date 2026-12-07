import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useQuery } from "@tanstack/react-query";
import { createContext, useContext } from "react";

import { fetchRelatedInstanceDetails } from "@/services/fetchRelatedInstanceDetails";
import type { ResolvedAsset } from "@/types/asset";
import type { RelatedAssetRef } from "@/types/evidence";

const defaultDependencies = {
	useCogniteSdk,
	fetchRelatedInstanceDetails,
};

export type RelatedInstanceDetailsContextType = typeof defaultDependencies;

export const RelatedInstanceDetailsContext =
	createContext<RelatedInstanceDetailsContextType>(defaultDependencies);

export function useRelatedInstanceDetails(ref: RelatedAssetRef | null) {
	const {
		useCogniteSdk: useSdk,
		fetchRelatedInstanceDetails: fetchRelatedDetails,
	} = useContext(RelatedInstanceDetailsContext);
	const sdk = useSdk();

	return useQuery<ResolvedAsset, Error>({
		queryKey: [
			"related-instance-details",
			ref?.type,
			ref?.space,
			ref?.externalId,
		],
		queryFn: async () => {
			if (!sdk) throw new Error("CogniteClient not available");
			if (!ref) throw new Error("Instance reference is required");
			return fetchRelatedDetails(sdk, ref);
		},
		enabled: Boolean(sdk && ref),
		staleTime: 60_000,
	});
}
