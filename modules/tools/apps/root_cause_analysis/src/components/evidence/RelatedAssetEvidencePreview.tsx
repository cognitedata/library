import { InstanceEvidencePreview } from "@/components/evidence/InstanceEvidencePreview";
import type { RelatedAssetRef } from "@/types/evidence";

export function RelatedAssetEvidencePreview({
	asset,
}: {
	asset: RelatedAssetRef;
}) {
	return <InstanceEvidencePreview instance={asset} kind="related" />;
}
