import { Button } from '@cognite/aura/components/button';
import { IconX } from '@tabler/icons-react';

import { EvidencePreviewContent } from '@/components/evidence/EvidencePreviewContent';
import { ghostIconButtonClassName, OpenInFusionLink } from '@/components/evidence/OpenInFusionLink';
import type { EvidencePreviewTarget } from '@/hooks/useEvidencePreview';
import { cn } from '@/lib/utils';
import { getEvidencePreviewFusionUrl } from '@/utils/evidenceFusionUrl';
import { evidencePreviewTitle } from '@/utils/evidencePreviewTitle';

export interface EvidencePreviewChromeProps {
  preview: EvidencePreviewTarget;
  onClose: () => void;
  className?: string;
}

export function EvidencePreviewChrome({
  preview,
  onClose,
  className,
}: EvidencePreviewChromeProps) {
  const title = evidencePreviewTitle(preview);
  const description = preview.ref.description?.trim();
  const showDescription = Boolean(description && description !== title);
  const isFilePreview = preview.kind === 'file';
  const fusionUrl = getEvidencePreviewFusionUrl(preview);

  return (
    <div
      className={cn(
        'min-h-0 flex-1',
        isFilePreview ? 'flex flex-col overflow-hidden' : 'overflow-y-auto',
        className,
      )}
    >
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0 flex-1">
          <p className="truncate text-sm font-semibold text-foreground">{title}</p>
          <p className="truncate text-xs text-muted-foreground">
            {preview.kind} · {preview.ref.space}:{preview.ref.externalId}
          </p>
          {showDescription && (
            <p className="mt-1 line-clamp-3 text-xs text-muted-foreground">{description}</p>
          )}
        </div>
        <div className="flex shrink-0 items-center gap-1">
          {fusionUrl ? <OpenInFusionLink href={fusionUrl} /> : null}
          <Button
            type="button"
            variant="ghost"
            size="icon"
            onClick={onClose}
            aria-label="Close preview"
            className={ghostIconButtonClassName}
          >
            <IconX className="size-4" aria-hidden />
          </Button>
        </div>
      </div>
      <div
        className={cn(
          'mt-2',
          isFilePreview && 'flex min-h-0 flex-1 flex-col overflow-hidden',
        )}
      >
        <EvidencePreviewContent preview={preview} />
      </div>
    </div>
  );
}
