import type { ReactNode } from "react";
import { useMemo } from "react";

import {
	buildInstanceRefIndex,
	buildRelatedAssetIndex,
	createEmptyByKind,
	type SourceRefInstance,
	SourceRefResolverContext,
	useSourceRefLinkViewModel,
	type ValidSourceRefs,
	ValidSourceRefsContext,
} from "@/hooks/useSourceRefLinkViewModel";
import { useSourceRefResolver } from "@/hooks/useSourceRefResolver";
import {
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	type DataRetrievalRefResourceId,
} from "@/services/dataRetrievalTypes";
import {
	getSourceRefBadgeClasses,
	SOURCE_REF_BADGE_STYLES,
} from "@/services/sourceRefBadgeStyles";
import type { RelatedAssetRef } from "@/types/evidence";

export type { SourceRefInstance };

export function ValidSourceRefsProvider({
	instances = {},
	relatedAssets = [],
	sessionKey,
	children,
}: {
	instances?: Partial<
		Record<DataRetrievalRefResourceId, readonly SourceRefInstance[]>
	>;
	relatedAssets?: readonly RelatedAssetRef[];
	sessionKey?: string | null;
	children: ReactNode;
}) {
	const refs = useMemo<ValidSourceRefs>(() => {
		const byKind = createEmptyByKind();
		const displayNames: Record<string, string> = {};

		for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
			const indexed = buildInstanceRefIndex(instances[def.id] ?? []);
			byKind[def.id] = indexed.keys;
			Object.assign(displayNames, indexed.displayNames);
		}

		const related = buildRelatedAssetIndex(relatedAssets);
		Object.assign(displayNames, related.displayNames);

		return {
			byKind,
			relatedAssets: related.keys,
			assetTypes: related.assetTypes,
			displayNames,
		};
	}, [instances, relatedAssets]);

	const resolver = useSourceRefResolver(sessionKey);

	return (
		<ValidSourceRefsContext.Provider value={refs}>
			<SourceRefResolverContext.Provider value={resolver}>
				{children}
			</SourceRefResolverContext.Provider>
		</ValidSourceRefsContext.Provider>
	);
}

const BADGE_CONFIG = SOURCE_REF_BADGE_STYLES;

interface SourceRefLinkProps {
	children?: ReactNode;
	href?: string;
}

export function SourceRefLink({ children, href, ...rest }: SourceRefLinkProps) {
	const {
		hasHref,
		isResolved,
		badgeType,
		displayName,
		linkLabel,
		handleClick,
	} = useSourceRefLinkViewModel({ href, children });

	if (!hasHref) {
		return <span {...rest}>{children}</span>;
	}

	if (!isResolved || !badgeType) {
		return <span {...rest}>{linkLabel || children}</span>;
	}

	const { icon: Icon, label } = BADGE_CONFIG[badgeType];

	return (
		<button
			type="button"
			onClick={handleClick}
			title={`View ${label}: ${displayName}`}
			className={`inline-flex items-center gap-1 px-1.5 py-0.5 rounded-md border text-xs font-medium cursor-pointer transition-colors ${getSourceRefBadgeClasses(badgeType)}`}
			{...rest}
		>
			<Icon className="w-3 h-3 shrink-0" />
			<span className="truncate max-w-[200px]">{displayName}</span>
		</button>
	);
}
