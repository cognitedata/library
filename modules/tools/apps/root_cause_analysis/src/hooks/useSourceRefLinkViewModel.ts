import {
	createContext,
	type MouseEvent as ReactMouseEvent,
	type ReactNode,
	useCallback,
	useContext,
	useEffect,
} from "react";

import {
	type EvidencePreviewTarget,
	useEvidencePreview,
} from "@/hooks/useEvidencePreview";
import type { RelatedAssetInstanceType } from "@/services/cdfViews";
import {
	ALL_CDF_SOURCE_REF_TYPES,
	type CdfSourceRefType,
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	type DataRetrievalRefResourceId,
	getRefResourceBySourceRefType,
	isRegistryCdfSourceRefType,
	isRelatedAssetSourceRefType,
	previewTargetKindForRefResourceDef,
	type RegistryCdfSourceRefType,
} from "@/services/dataRetrievalTypes";
import type { ParsedCdfSourceRef } from "@/services/resolveSourceRefInstance";
import type { RelatedAssetRef } from "@/types/evidence";

export interface SourceRefInstance {
	space: string;
	externalId: string;
	name?: string | null;
}

export interface ValidSourceRefs {
	byKind: Record<DataRetrievalRefResourceId, Set<string>>;
	relatedAssets: Set<string>;
	assetTypes: Record<string, RelatedAssetInstanceType>;
	displayNames: Record<string, string>;
}

export interface SourceRefResolverContextValue {
	ensureResolved: (ref: ParsedCdfSourceRef) => void;
}

const EMPTY_SET = new Set<string>();

function instanceRefKey(space: string, externalId: string): string {
	return `${space}:${externalId}`;
}

export function buildInstanceRefIndex(
	instances: readonly SourceRefInstance[]
): {
	keys: Set<string>;
	displayNames: Record<string, string>;
} {
	const keys = new Set<string>();
	const displayNames: Record<string, string> = {};

	for (const instance of instances) {
		const key = instanceRefKey(instance.space, instance.externalId);
		keys.add(key);
		const name = instance.name?.trim();
		if (name) {
			displayNames[key] = name;
		}
	}

	return { keys, displayNames };
}

export function buildRelatedAssetIndex(assets: readonly RelatedAssetRef[]): {
	keys: Set<string>;
	displayNames: Record<string, string>;
	assetTypes: Record<string, RelatedAssetInstanceType>;
} {
	const keys = new Set<string>();
	const displayNames: Record<string, string> = {};
	const assetTypes: Record<string, RelatedAssetInstanceType> = {};

	for (const asset of assets) {
		if (!asset.space || !asset.externalId) continue;
		const key = instanceRefKey(asset.space, asset.externalId);
		keys.add(key);
		assetTypes[key] = asset.type;
		const name = asset.name?.trim();
		if (name) {
			displayNames[key] = name;
		}
	}

	return { keys, displayNames, assetTypes };
}

export function createEmptyByKind(): Record<
	DataRetrievalRefResourceId,
	Set<string>
> {
	return Object.fromEntries(
		DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => [def.id, EMPTY_SET])
	) as Record<DataRetrievalRefResourceId, Set<string>>;
}

const EMPTY_REFS: ValidSourceRefs = {
	byKind: createEmptyByKind(),
	relatedAssets: EMPTY_SET,
	assetTypes: {},
	displayNames: {},
};

export const ValidSourceRefsContext =
	createContext<ValidSourceRefs>(EMPTY_REFS);

const noopResolver: SourceRefResolverContextValue = {
	ensureResolved: () => {},
};

export const SourceRefResolverContext =
	createContext<SourceRefResolverContextValue>(noopResolver);

const defaultDependencies = {
	useEvidencePreview,
};

export type SourceRefLinkViewModelContextType = typeof defaultDependencies;

export const SourceRefLinkViewModelContext =
	createContext<SourceRefLinkViewModelContextType>(defaultDependencies);

const CDF_SOURCE_REF_PREFIX = "https://cdf-source-ref/";

const KNOWN_CDF_SOURCE_REF_TYPES = new Set<CdfSourceRefType>(
	ALL_CDF_SOURCE_REF_TYPES
);

function safeDecodeURIComponent(value: string): string {
	try {
		return decodeURIComponent(value);
	} catch {
		return value;
	}
}

function parseCdfHref(href: string): ParsedCdfSourceRef | null {
	if (!href.startsWith(CDF_SOURCE_REF_PREFIX)) return null;

	const rest = href.slice(CDF_SOURCE_REF_PREFIX.length);
	const typeEnd = rest.indexOf("/");
	if (typeEnd === -1) return null;

	const type = rest.slice(0, typeEnd);
	if (!KNOWN_CDF_SOURCE_REF_TYPES.has(type as CdfSourceRefType)) {
		return null;
	}

	const afterType = rest.slice(typeEnd + 1);
	const spaceEnd = afterType.indexOf("/");
	if (spaceEnd === -1) return null;

	const space = safeDecodeURIComponent(afterType.slice(0, spaceEnd));
	const externalId = safeDecodeURIComponent(afterType.slice(spaceEnd + 1));
	if (!space || !externalId) return null;

	return { type: type as CdfSourceRefType, space, externalId };
}

function splitInstanceRefKey(refKey: string): {
	space: string;
	externalId: string;
} {
	const separator = refKey.indexOf(":");
	if (separator === -1) {
		return { space: "", externalId: refKey };
	}
	return {
		space: refKey.slice(0, separator),
		externalId: refKey.slice(separator + 1),
	};
}

function findInstanceRefKey(
	keys: Set<string>,
	space: string,
	externalId: string
): string | null {
	const exact = instanceRefKey(space, externalId);
	if (keys.has(exact)) return exact;

	const suffix = `:${externalId}`;
	const matches = [...keys].filter((key) => key.endsWith(suffix));
	if (matches.length === 1) return matches[0];
	return null;
}

function extractLinkLabel(children: ReactNode): string {
	if (children == null || typeof children === "boolean") return "";
	if (typeof children === "string" || typeof children === "number") {
		return String(children);
	}
	if (Array.isArray(children)) {
		return children.map(extractLinkLabel).join("");
	}
	if (typeof children === "object" && "props" in children) {
		const element = children as { props?: { children?: ReactNode } };
		return extractLinkLabel(element.props?.children);
	}
	return "";
}

function previewTargetForRegistryRef(
	ref: ParsedCdfSourceRef & { type: RegistryCdfSourceRefType },
	displayName: string
): EvidencePreviewTarget {
	const def = getRefResourceBySourceRefType(ref.type);
	const baseRef = {
		space: ref.space,
		externalId: ref.externalId,
		name: displayName,
	};

	return { kind: previewTargetKindForRefResourceDef(def), ref: baseRef };
}

export interface SourceRefLinkViewModel {
	hasHref: boolean;
	isResolved: boolean;
	badgeType: CdfSourceRefType | null;
	displayName: string;
	linkLabel: string;
	handleClick: (e: ReactMouseEvent) => void;
}

export function useSourceRefLinkViewModel({
	href,
	children,
}: {
	href?: string;
	children?: ReactNode;
}): SourceRefLinkViewModel {
	const { useEvidencePreview: usePreview } = useContext(
		SourceRefLinkViewModelContext
	);
	const { openPreview } = usePreview();
	const validRefs = useContext(ValidSourceRefsContext);
	const { ensureResolved } = useContext(SourceRefResolverContext);
	const parsed = href ? parseCdfHref(href) : null;

	const isAssetRef = parsed ? isRelatedAssetSourceRefType(parsed.type) : false;
	const resourceId =
		parsed && isRegistryCdfSourceRefType(parsed.type)
			? getRefResourceBySourceRefType(parsed.type).id
			: null;

	const resolvedRefKey = parsed
		? isAssetRef
			? findInstanceRefKey(
					validRefs.relatedAssets,
					parsed.space,
					parsed.externalId
				)
			: resourceId
				? findInstanceRefKey(
						validRefs.byKind[resourceId],
						parsed.space,
						parsed.externalId
					)
				: null
		: null;

	useEffect(() => {
		if (!parsed || resolvedRefKey) return;
		ensureResolved(parsed);
	}, [parsed, resolvedRefKey, ensureResolved]);

	const ref =
		parsed && resolvedRefKey
			? (() => {
					const { space, externalId } = splitInstanceRefKey(resolvedRefKey);
					return { type: parsed.type, space, externalId };
				})()
			: null;

	const linkLabel = extractLinkLabel(children);

	const displayName =
		(resolvedRefKey && validRefs.displayNames[resolvedRefKey]) ||
		linkLabel ||
		ref?.externalId ||
		"";

	const badgeType: CdfSourceRefType | null = ref
		? isAssetRef
			? (validRefs.assetTypes[resolvedRefKey ?? ""] ?? ref.type)
			: ref.type
		: null;

	const handleClick = useCallback(
		(e: ReactMouseEvent) => {
			if (!ref || !badgeType) return;
			e.preventDefault();

			if (isRelatedAssetSourceRefType(badgeType)) {
				openPreview({
					kind: "relatedAsset",
					ref: {
						space: ref.space,
						externalId: ref.externalId,
						type: badgeType,
						name: displayName,
					},
				});
				return;
			}

			if (isRegistryCdfSourceRefType(badgeType)) {
				openPreview(
					previewTargetForRegistryRef(
						{ type: badgeType, space: ref.space, externalId: ref.externalId },
						displayName
					)
				);
			}
		},
		[ref, badgeType, displayName, openPreview]
	);

	return {
		hasHref: Boolean(href),
		isResolved: Boolean(ref && badgeType),
		badgeType,
		displayName,
		linkLabel,
		handleClick,
	};
}
