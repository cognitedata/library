import { createContext, useCallback, useContext, useEffect, useMemo } from 'react';
import type { ReactNode } from 'react';

import {
  useEvidencePreview,
  type EvidencePreviewTarget,
} from '@/hooks/useEvidencePreview';
import { useSourceRefResolver } from '@/hooks/useSourceRefResolver';
import type { RelatedAssetInstanceType } from '@/services/cdfViews';
import {
  ALL_CDF_SOURCE_REF_TYPES,
  DATA_RETRIEVAL_REF_RESOURCE_DEFS,
  type CdfSourceRefType,
  type DataRetrievalRefResourceId,
  type RegistryCdfSourceRefType,
  getRefResourceBySourceRefType,
  isRelatedAssetSourceRefType,
  isRegistryCdfSourceRefType,
  previewTargetKindForRefResourceDef,
} from '@/services/dataRetrievalTypes';
import type { ParsedCdfSourceRef } from '@/services/resolveSourceRefInstance';
import {
  getSourceRefBadgeClasses,
  SOURCE_REF_BADGE_STYLES,
} from '@/services/sourceRefBadgeStyles';
import type { RelatedAssetRef } from '@/types/evidence';

export interface SourceRefInstance {
  space: string;
  externalId: string;
  name?: string | null;
}

function instanceRefKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

function buildInstanceRefIndex(instances: readonly SourceRefInstance[]): {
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

function buildRelatedAssetIndex(assets: readonly RelatedAssetRef[]): {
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

interface ValidSourceRefs {
  byKind: Record<DataRetrievalRefResourceId, Set<string>>;
  relatedAssets: Set<string>;
  assetTypes: Record<string, RelatedAssetInstanceType>;
  displayNames: Record<string, string>;
}

const EMPTY_SET = new Set<string>();

function createEmptyByKind(): Record<DataRetrievalRefResourceId, Set<string>> {
  return Object.fromEntries(
    DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => [def.id, EMPTY_SET]),
  ) as Record<DataRetrievalRefResourceId, Set<string>>;
}

const EMPTY_REFS: ValidSourceRefs = {
  byKind: createEmptyByKind(),
  relatedAssets: EMPTY_SET,
  assetTypes: {},
  displayNames: {},
};

const ValidSourceRefsContext = createContext<ValidSourceRefs>(EMPTY_REFS);

interface SourceRefResolverContextValue {
  ensureResolved: (ref: ParsedCdfSourceRef) => void;
}

const noopResolver: SourceRefResolverContextValue = {
  ensureResolved: () => {},
};

const SourceRefResolverContext =
  createContext<SourceRefResolverContextValue>(noopResolver);

export function ValidSourceRefsProvider({
  instances = {},
  relatedAssets = [],
  sessionKey,
  children,
}: {
  instances?: Partial<Record<DataRetrievalRefResourceId, readonly SourceRefInstance[]>>;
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

const CDF_SOURCE_REF_PREFIX = 'https://cdf-source-ref/';

const KNOWN_CDF_SOURCE_REF_TYPES = new Set<CdfSourceRefType>(ALL_CDF_SOURCE_REF_TYPES);

function parseCdfHref(href: string): ParsedCdfSourceRef | null {
  if (!href.startsWith(CDF_SOURCE_REF_PREFIX)) return null;

  const rest = href.slice(CDF_SOURCE_REF_PREFIX.length);
  const typeEnd = rest.indexOf('/');
  if (typeEnd === -1) return null;

  const type = rest.slice(0, typeEnd);
  if (!KNOWN_CDF_SOURCE_REF_TYPES.has(type as CdfSourceRefType)) {
    return null;
  }

  const afterType = rest.slice(typeEnd + 1);
  const spaceEnd = afterType.indexOf('/');
  if (spaceEnd === -1) return null;

  const space = decodeURIComponent(afterType.slice(0, spaceEnd));
  const externalId = decodeURIComponent(afterType.slice(spaceEnd + 1));
  if (!space || !externalId) return null;

  return { type: type as CdfSourceRefType, space, externalId };
}

function splitInstanceRefKey(refKey: string): { space: string; externalId: string } {
  const separator = refKey.indexOf(':');
  if (separator === -1) {
    return { space: '', externalId: refKey };
  }
  return {
    space: refKey.slice(0, separator),
    externalId: refKey.slice(separator + 1),
  };
}

function findInstanceRefKey(
  keys: Set<string>,
  space: string,
  externalId: string,
): string | null {
  const exact = instanceRefKey(space, externalId);
  if (keys.has(exact)) return exact;

  const suffix = `:${externalId}`;
  const matches = [...keys].filter((key) => key.endsWith(suffix));
  if (matches.length === 1) return matches[0];
  return null;
}

function extractLinkLabel(children: ReactNode): string {
  if (children == null || typeof children === 'boolean') return '';
  if (typeof children === 'string' || typeof children === 'number') {
    return String(children);
  }
  if (Array.isArray(children)) {
    return children.map(extractLinkLabel).join('');
  }
  if (typeof children === 'object' && 'props' in children) {
    const element = children as { props?: { children?: ReactNode } };
    return extractLinkLabel(element.props?.children);
  }
  return '';
}

const BADGE_CONFIG = SOURCE_REF_BADGE_STYLES;

function previewTargetForRegistryRef(
  ref: ParsedCdfSourceRef & { type: RegistryCdfSourceRefType },
  displayName: string,
): EvidencePreviewTarget {
  const def = getRefResourceBySourceRefType(ref.type);
  const baseRef = {
    space: ref.space,
    externalId: ref.externalId,
    name: displayName,
  };

  return { kind: previewTargetKindForRefResourceDef(def), ref: baseRef };
}

interface SourceRefLinkProps {
  children?: ReactNode;
  href?: string;
}

export function SourceRefLink({ children, href, ...rest }: SourceRefLinkProps) {
  const { openPreview } = useEvidencePreview();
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
      ? findInstanceRefKey(validRefs.relatedAssets, parsed.space, parsed.externalId)
      : resourceId
        ? findInstanceRefKey(validRefs.byKind[resourceId], parsed.space, parsed.externalId)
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
    '';

  const badgeType: CdfSourceRefType | null = ref
    ? isAssetRef
      ? (validRefs.assetTypes[resolvedRefKey ?? ''] ?? ref.type)
      : ref.type
    : null;

  const handleClick = useCallback(
    (e: React.MouseEvent) => {
      if (!ref || !badgeType) return;
      e.preventDefault();

      if (isRelatedAssetSourceRefType(badgeType)) {
        openPreview({
          kind: 'relatedAsset',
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
            displayName,
          ),
        );
      }
    },
    [ref, badgeType, displayName, openPreview],
  );

  if (!href) {
    return <span {...rest}>{children}</span>;
  }

  if (!ref || !badgeType) {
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
