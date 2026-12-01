import { IconSettings } from '@tabler/icons-react';

import { cn } from '@/lib/utils';
import {
  getPreviewDisplayPropertiesForView,
  getRelatedAssetView,
  type RelatedAssetInstanceType,
} from '@/services/cdfViews';
import { getSourceRefBadgeIconClassName } from '@/services/sourceRefBadgeStyles';
import type { ResolvedAsset } from '@/types/asset';
import { filterPreviewProperties, formatDisplayableProperty } from '@/utils/assetProperties';

interface AssetPropertyListProps {
  asset: ResolvedAsset;
  instanceType?: RelatedAssetInstanceType;
  /** When set, overrides view-derived preview property whitelist. */
  displayProperties?: readonly string[];
  heading?: string;
  showHeading?: boolean;
  bordered?: boolean;
}

export function AssetPropertyList({
  asset,
  instanceType = 'asset',
  displayProperties,
  heading,
  showHeading = true,
  bordered,
}: AssetPropertyListProps) {
  const view = getRelatedAssetView(instanceType);
  const whitelist = displayProperties ?? getPreviewDisplayPropertiesForView(view) ?? null;
  const entries = Object.entries(
    filterPreviewProperties(asset.properties, whitelist),
  ).filter(([key]) => !['name', 'description'].includes(key));
  const showBorder = bordered ?? showHeading;

  return (
    <section
      className={cn(
        showBorder && 'rounded-lg border border-border bg-muted/20 p-5',
      )}
    >
      {showHeading ? (
        <h2 className="mb-4 flex items-center gap-2 text-xl font-semibold text-foreground">
          <IconSettings
            className={cn('h-4 w-4', getSourceRefBadgeIconClassName(instanceType))}
            aria-hidden
          />
          {heading ?? `${view.entityLabel} properties`}
        </h2>
      ) : null}
      {entries.length > 0 ? (
        <dl className="grid grid-cols-1 gap-y-2.5">
          {entries.map(([key, value]) => (
            <div key={key} className="flex min-w-0 items-start justify-between gap-3 text-xs">
              <dt className="max-w-[40%] shrink-0 truncate text-muted-foreground">{key}</dt>
              <dd
                className="min-w-0 break-words text-right font-medium text-foreground"
                title={formatDisplayableProperty(value)}
              >
                {formatDisplayableProperty(value)}
              </dd>
            </div>
          ))}
        </dl>
      ) : (
        <p className="text-xs text-muted-foreground">
          {showHeading
            ? `No additional properties available for this ${view.entityLabel.toLowerCase()}.`
            : 'No additional properties available.'}
        </p>
      )}
    </section>
  );
}
