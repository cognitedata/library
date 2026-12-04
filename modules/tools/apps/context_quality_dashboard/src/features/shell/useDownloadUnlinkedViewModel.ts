import { useMutation } from '@tanstack/react-query';

import { useExportService } from '../../services/useServices';

/**
 * The Excel files of the unlinked items. `list` finds the files of the latest exports (`data` is empty when no run has
 * written any); `download` makes a link for one file and starts the browser download.
 */
export function useDownloadUnlinkedViewModel() {
  const exportService = useExportService();
  const list = useMutation({ mutationFn: () => exportService.listUnlinkedFiles() });
  const download = useMutation({
    mutationFn: async (externalId: string) => {
      const url = await exportService.getDownloadUrl(externalId);
      const link = document.createElement('a');
      link.href = url;
      link.rel = 'noopener';
      document.body.appendChild(link);
      link.click();
      link.remove();
    },
  });
  return { list, download };
}
