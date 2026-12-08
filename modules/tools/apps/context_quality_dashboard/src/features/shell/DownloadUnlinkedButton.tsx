import { Button } from '@cognite/aura/components/button';
import { useState } from 'react';

import { useLanguage } from '../../i18n/useLanguage';

import { UnlinkedFilesDialog } from './UnlinkedFilesDialog';
import { useDownloadUnlinkedViewModel } from './useDownloadUnlinkedViewModel';

/** Opens the list of the Excel files that hold every unlinked item, a group of files for each dimension. */
export function DownloadUnlinkedButton() {
  const { t } = useLanguage();
  const { list, download } = useDownloadUnlinkedViewModel();
  const [open, setOpen] = useState(false);

  const groups = list.data ?? [];
  const unavailable = list.isSuccess && groups.length === 0;
  const label = list.isPending
    ? t('download.unlinked.preparing')
    : list.isError
      ? t('download.unlinked.failed')
      : unavailable
        ? t('download.unlinked.unavailable')
        : t('download.unlinked.label');

  return (
    <>
      <Button
        variant="outline"
        size="sm"
        onClick={() => {
          download.reset();
          list.mutate(undefined, { onSuccess: (found) => setOpen(found.length > 0) });
        }}
        disabled={list.isPending}
        title={unavailable ? t('download.unlinked.unavailableHint') : undefined}
        data-testid="download-unlinked"
      >
        {label}
      </Button>
      <UnlinkedFilesDialog
        open={open}
        onOpenChange={setOpen}
        groups={groups}
        onDownload={(externalId) => download.mutate(externalId)}
        downloading={download.isPending ? download.variables : undefined}
        failed={download.isError}
      />
    </>
  );
}
