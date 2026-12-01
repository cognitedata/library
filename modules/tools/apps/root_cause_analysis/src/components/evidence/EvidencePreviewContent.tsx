import { FileEvidencePreview } from '@/components/evidence/FileEvidencePreview';
import { InstanceEvidencePreview } from '@/components/evidence/InstanceEvidencePreview';
import { RelatedAssetEvidencePreview } from '@/components/evidence/RelatedAssetEvidencePreview';
import { TimeSeriesEvidencePreview } from '@/components/evidence/TimeSeriesEvidencePreview';
import type { EvidencePreviewTarget } from '@/hooks/useEvidencePreview';
import { isInstancePreviewKind } from '@/services/dataRetrievalTypes';

export function EvidencePreviewContent({ preview }: { preview: EvidencePreviewTarget }) {
  if (preview.kind === 'file') {
    return (
      <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
        <FileEvidencePreview file={preview.ref} />
      </div>
    );
  }

  if (preview.kind === 'timeSeries') {
    return <TimeSeriesEvidencePreview timeSeries={preview.ref} />;
  }

  if (isInstancePreviewKind(preview.kind)) {
    return <InstanceEvidencePreview instance={preview.ref} kind={preview.kind} />;
  }

  if (preview.kind === 'relatedAsset') {
    return <RelatedAssetEvidencePreview asset={preview.ref} />;
  }

  throw new Error(`Unsupported evidence preview kind: ${String(preview.kind)}`);
}
