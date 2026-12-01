import type { EvidencePreviewTarget } from '@/hooks/useEvidencePreview';

export function evidencePreviewTitle(preview: EvidencePreviewTarget): string {
  return preview.ref.name ?? preview.ref.description ?? preview.ref.externalId;
}
