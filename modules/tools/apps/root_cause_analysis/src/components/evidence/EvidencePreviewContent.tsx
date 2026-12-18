import { FileEvidencePreview } from "@/components/evidence/FileEvidencePreview";
import { InstanceEvidencePreview } from "@/components/evidence/InstanceEvidencePreview";
import { TimeSeriesEvidencePreview } from "@/components/evidence/TimeSeriesEvidencePreview";
import type { EvidencePreviewTarget } from "@/hooks/useEvidencePreview";
import { isInstancePreviewKind } from "@/services/dataRetrievalTypes";

export function EvidencePreviewContent({
	preview,
}: {
	preview: EvidencePreviewTarget;
}) {
	if (preview.kind === "file") {
		return <FileEvidencePreview file={preview.ref} />;
	}

	if (preview.kind === "timeSeries") {
		return <TimeSeriesEvidencePreview timeSeries={preview.ref} />;
	}

	if (isInstancePreviewKind(preview.kind)) {
		return (
			<InstanceEvidencePreview instance={preview.ref} kind={preview.kind} />
		);
	}

	if (preview.kind === "relatedAsset") {
		return <InstanceEvidencePreview instance={preview.ref} kind="related" />;
	}

	throw new Error(`Unsupported evidence preview kind: ${String(preview.kind)}`);
}
