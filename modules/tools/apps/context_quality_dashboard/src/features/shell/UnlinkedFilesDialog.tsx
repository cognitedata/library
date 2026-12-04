import { Alert, AlertDescription } from '@cognite/aura/components/alert';
import { Button } from '@cognite/aura/components/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from '@cognite/aura/components/dialog';

import { interpolate } from '../../i18n/interpolate';
import { useLanguage } from '../../i18n/useLanguage';
import type { UnlinkedFileGroup } from '../../services/ExportService';

type UnlinkedFilesDialogProps = {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  groups: UnlinkedFileGroup[];
  onDownload: (externalId: string) => void;
  /** The file whose link is being made. */
  downloading: string | undefined;
  failed: boolean;
};

/**
 * The Excel files of the unlinked items. A dimension with few items has one file; one with many has several, because
 * a file holds a fixed number of rows.
 */
export function UnlinkedFilesDialog({
  open,
  onOpenChange,
  groups,
  onDownload,
  downloading,
  failed,
}: UnlinkedFilesDialogProps) {
  const { t } = useLanguage();

  const dimensionName = (dimension: string): string => {
    if (dimension === 'configured') {
      return t('download.unlinked.dialog.configured');
    }
    const label = t(`dimension.${dimension}`);
    return label === `dimension.${dimension}` ? dimension : label; // a dimension this app does not know by name
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-lg" showCloseButton closeButtonLabel={t('download.unlinked.dialog.close')} data-testid="download-unlinked-dialog">
        <DialogHeader>
          <DialogTitle>{t('download.unlinked.dialog.title')}</DialogTitle>
          <DialogDescription>{t('download.unlinked.dialog.body')}</DialogDescription>
        </DialogHeader>
        <ul className="flex flex-col gap-3">
          {groups.map((group) => (
            <li key={group.dimension} className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-sm font-medium">
                {dimensionName(group.dimension)}
              </span>
              <span className="flex flex-wrap gap-2">
                {group.files.map((file) => (
                  <Button
                    key={file.externalId}
                    variant="outline"
                    size="sm"
                    disabled={downloading !== undefined}
                    onClick={() => onDownload(file.externalId)}
                    data-testid={`download-unlinked-file-${file.externalId}`}
                  >
                    {group.files.length === 1
                      ? t('download.unlinked.dialog.download')
                      : interpolate(t('download.unlinked.dialog.part'), { part: String(file.part) })}
                  </Button>
                ))}
              </span>
            </li>
          ))}
        </ul>
        {failed ? (
          <Alert variant="error" role="alert">
            <AlertDescription>{t('download.unlinked.dialog.failed')}</AlertDescription>
          </Alert>
        ) : null}
      </DialogContent>
    </Dialog>
  );
}
