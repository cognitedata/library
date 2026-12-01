import { Loader } from '@cognite/aura/components/loader';

import { AssetPropertyList } from '@/components/equipment/AssetPropertyList';
import { useInstancePreviewDetails } from '@/hooks/useInstancePreviewDetails';
import { getInstancePreviewConfigForKind, type InstancePreviewViewKind } from '@/services/cdfViews';
import type { InstanceRef } from '@/services/dataRetrievalTypes';

export function InstanceEvidencePreview({
  instance,
  kind,
}: {
  instance: InstanceRef;
  kind: InstancePreviewViewKind;
}) {
  const previewConfig = getInstancePreviewConfigForKind(kind);
  const { data, isLoading, error } = useInstancePreviewDetails(instance, kind);

  if (isLoading) {
    return (
      <div className="flex items-center gap-2 py-8 text-sm text-muted-foreground">
        <Loader size={16} />
        Loading {previewConfig.description.toLowerCase()} details…
      </div>
    );
  }

  if (error || !data) {
    return (
      <p className="py-4 text-sm text-muted-foreground">
        {error?.message ?? `${previewConfig.description} details unavailable.`}
      </p>
    );
  }

  return (
    <AssetPropertyList
      asset={data}
      displayProperties={previewConfig.priorityProperties}
      showHeading={false}
      bordered={false}
    />
  );
}
