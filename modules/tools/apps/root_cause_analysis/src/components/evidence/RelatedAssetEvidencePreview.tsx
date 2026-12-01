import { Loader } from '@cognite/aura/components/loader';

import { AssetPropertyList } from '@/components/equipment/AssetPropertyList';
import { useRelatedInstanceDetails } from '@/hooks/useRelatedInstanceDetails';
import { getRelatedAssetView } from '@/services/cdfViews';
import type { RelatedAssetRef } from '@/types/evidence';

export function RelatedAssetEvidencePreview({ asset }: { asset: RelatedAssetRef }) {
  const { data, isLoading, error } = useRelatedInstanceDetails(asset);
  const view = getRelatedAssetView(asset.type);

  if (isLoading) {
    return (
      <div className="flex items-center gap-2 py-8 text-sm text-muted-foreground">
        <Loader size={16} />
        Loading {view.entityLabel.toLowerCase()} details…
      </div>
    );
  }

  if (error || !data) {
    return (
      <p className="py-4 text-sm text-muted-foreground">
        {error?.message ?? `${view.entityLabel} details unavailable.`}
      </p>
    );
  }

  return (
    <AssetPropertyList asset={data} instanceType={asset.type} showHeading={false} bordered={false} />
  );
}
