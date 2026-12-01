import { useCogniteSdk } from '@cognite/app-sdk/react';
import { Button } from '@cognite/aura/components/button';
import { Loader } from '@cognite/aura/components/loader';
import { IconZoomIn, IconZoomOut } from '@tabler/icons-react';
import { useCallback, useEffect, useMemo, useState } from 'react';

import { clearAllFileCache, CogniteFileViewer } from '@/cognite-file-viewer';
import type { InstanceRef } from '@/services/dataRetrievalTypes';

const INITIAL_PAGE = 1;
const INITIAL_ZOOM = 1;
const ZOOM_STEP = 0.25;
const MIN_ZOOM = 0.25;
const MAX_ZOOM = 5;

export function FileEvidencePreview({ file }: { file: InstanceRef }) {
  const sdk = useCogniteSdk();
  const [page, setPage] = useState(INITIAL_PAGE);
  const [numPages, setNumPages] = useState(0);
  const [zoom, setZoom] = useState(INITIAL_ZOOM);

  const fileKey = `${file.space}:${file.externalId}`;
  const source = useMemo(
    () => ({
      type: 'instanceId' as const,
      space: file.space,
      externalId: file.externalId,
    }),
    [file.space, file.externalId],
  );

  useEffect(() => {
    clearAllFileCache();
    // eslint-disable-next-line react-hooks/set-state-in-effect -- reset viewer when switching files
    setPage(INITIAL_PAGE);
    setNumPages(0);
    setZoom(INITIAL_ZOOM);
  }, [fileKey]);

  const zoomIn = useCallback(() => {
    setZoom((currentZoom) => Math.min(currentZoom + ZOOM_STEP, MAX_ZOOM));
  }, []);

  const zoomOut = useCallback(() => {
    setZoom((currentZoom) => Math.max(currentZoom - ZOOM_STEP, MIN_ZOOM));
  }, []);

  const resetZoom = useCallback(() => {
    setZoom(INITIAL_ZOOM);
  }, []);

  if (!sdk) {
    return (
      <div className="flex items-center gap-2 py-8 text-sm text-muted-foreground">
        <Loader size={16} />
        Loading file preview…
      </div>
    );
  }

  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <div className="relative min-h-0 flex-1 overflow-hidden rounded-md border border-border bg-muted/30">
        <CogniteFileViewer
          key={fileKey}
          source={source}
          client={sdk}
          page={page}
          onPageChange={setPage}
          onDocumentLoad={({ numPages: loadedNumPages }) => {
            setNumPages(loadedNumPages);
          }}
          zoom={zoom}
          onZoomChange={setZoom}
          minZoom={MIN_ZOOM}
          maxZoom={MAX_ZOOM}
          fitMode="width"
          className="h-full w-full"
          renderLoading={() => (
            <div className="flex h-full flex-col items-center justify-center gap-4">
              <Loader size={32} />
              <span className="text-sm text-muted-foreground">Loading preview…</span>
            </div>
          )}
          renderError={(error) => (
            <p className="p-4 text-sm text-muted-foreground">{error.message}</p>
          )}
          renderUnsupported={(mimeType) => (
            <p className="p-4 text-sm text-muted-foreground">
              Preview not available for this file type
              {mimeType ? ` (${mimeType})` : ''}.
            </p>
          )}
          style={{ height: '100%', width: '100%' }}
        />
      </div>

      {numPages > 0 && (
        <footer className="mt-3 flex shrink-0 items-center justify-between gap-2">
          <div className="flex items-center gap-2 text-xs text-muted-foreground">
            <Button
              variant="secondary"
              size="sm"
              onClick={() => setPage((currentPage) => Math.max(1, currentPage - 1))}
              disabled={page <= 1}
            >
              Previous
            </Button>
            <span className="min-w-16 text-center">
              {page} / {numPages}
            </span>
            <Button
              variant="secondary"
              size="sm"
              onClick={() => setPage((currentPage) => Math.min(numPages, currentPage + 1))}
              disabled={page >= numPages}
            >
              Next
            </Button>
          </div>

          <div className="flex items-center gap-1">
            <Button
              variant="secondary"
              size="icon-sm"
              onClick={zoomOut}
              disabled={zoom <= MIN_ZOOM}
              title="Zoom out"
              aria-label="Zoom out"
            >
              <IconZoomOut className="size-4" aria-hidden />
            </Button>
            <button
              type="button"
              onClick={resetZoom}
              className="min-w-10 text-center text-xs text-muted-foreground transition-colors hover:text-foreground"
              title="Reset zoom"
            >
              {Math.round(zoom * 100)}%
            </button>
            <Button
              variant="secondary"
              size="icon-sm"
              onClick={zoomIn}
              disabled={zoom >= MAX_ZOOM}
              title="Zoom in"
              aria-label="Zoom in"
            >
              <IconZoomIn className="size-4" aria-hidden />
            </Button>
          </div>
        </footer>
      )}
    </div>
  );
}
