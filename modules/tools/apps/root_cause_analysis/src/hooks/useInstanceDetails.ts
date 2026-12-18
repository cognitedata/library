import { useCogniteSdk } from "@cognite/app-sdk/react";
import { type UseQueryResult, useQuery } from "@tanstack/react-query";
import { createContext, useContext } from "react";

import { resolveAppConfig } from "@/app-config/load";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import { fetchAssetDetails } from "@/services/fetchAssetDetails";
import type { InstanceKind } from "@/services/fetchInstanceDetails";
import { fetchInstancePreviewDetails } from "@/services/fetchInstancePreviewDetails";
import { fetchRelatedInstanceDetails } from "@/services/fetchRelatedInstanceDetails";
import type { ResolvedAsset } from "@/types/asset";
import type { RelatedAssetRef } from "@/types/evidence";
import type { InstanceDirectRef } from "@/utils/cdfDirectRef";

const defaultDependencies = {
	useCogniteSdk,
	fetchAssetDetails,
	fetchInstancePreviewDetails,
	fetchRelatedInstanceDetails,
};

export type InstanceDetailsContextType = typeof defaultDependencies;

export const InstanceDetailsContext =
	createContext<InstanceDetailsContextType>(defaultDependencies);

export type InstanceDetailsKind = "asset" | "related" | InstanceKind;

export function useInstanceDetails(
	ref: InstanceDirectRef | null,
	kind: "asset"
): UseQueryResult<ResolvedAsset, Error>;
export function useInstanceDetails(
	ref: RelatedAssetRef | null,
	kind: "related"
): UseQueryResult<ResolvedAsset, Error>;
export function useInstanceDetails(
	ref: InstanceRef | null,
	kind: InstanceKind
): UseQueryResult<ResolvedAsset, Error>;
export function useInstanceDetails(
	ref: InstanceDirectRef | InstanceRef | RelatedAssetRef | null,
	kind: InstanceDetailsKind
): UseQueryResult<ResolvedAsset, Error>;
export function useInstanceDetails(
	ref: InstanceDirectRef | InstanceRef | RelatedAssetRef | null,
	kind: InstanceDetailsKind
): UseQueryResult<ResolvedAsset, Error> {
	const {
		useCogniteSdk: useSdk,
		fetchAssetDetails: fetchAsset,
		fetchInstancePreviewDetails: fetchPreview,
		fetchRelatedInstanceDetails: fetchRelated,
	} = useContext(InstanceDetailsContext);
	const sdk = useSdk();

	const relatedType =
		kind === "related" && ref && "type" in ref ? ref.type : undefined;

	return useQuery<ResolvedAsset, Error>({
		queryKey: [
			"instance-details",
			kind,
			relatedType,
			ref?.space,
			ref?.externalId,
		],
		queryFn: async () => {
			if (!sdk) throw new Error("CogniteClient not available");
			if (!ref) throw new Error("Instance reference is required");

			if (kind === "asset") {
				return fetchAsset(sdk, ref);
			}
			if (kind === "related") {
				return fetchRelated(sdk, ref as RelatedAssetRef);
			}
			return fetchPreview(sdk, ref as InstanceRef, kind);
		},
		enabled: Boolean(sdk && ref),
		staleTime: resolveAppConfig().limits.detailsStaleTimeMs,
	});
}
