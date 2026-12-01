import pdfWorker from 'pdfjs-dist/build/pdf.worker.min.mjs?url';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Document, Page, pdfjs } from 'react-pdf';
import type { PageCallback } from 'react-pdf/dist/shared/types.js';
import 'react-pdf/dist/Page/TextLayer.css';
import 'react-pdf/dist/Page/AnnotationLayer.css';

import { DocumentAnnotationOverlay } from './DocumentAnnotationOverlay';
import type { CogniteFileViewerProps } from './types';
import { useDocumentAnnotations } from './useDocumentAnnotations';
import { useViewport, computeBaseWidth } from './useViewport';

let pdfWorkerConfigured = false;

/** Configure pdf.js worker on first browser render (not at module load — avoids Node test errors). */
function ensurePdfWorkerConfigured(): void {
  if (pdfWorkerConfigured || typeof window === 'undefined') {
    return;
  }
  // Let pdf.js own the worker singleton — workerPort is torn down on Document
  // unmount and races PDFWorker.create when the file prop changes quickly.
  pdfjs.GlobalWorkerOptions.workerSrc = pdfWorker;
  pdfWorkerConfigured = true;
}

const PDF_LOAD_ERROR = new Error('Failed to load PDF');

function DefaultLoading() {
  return <div style={{ padding: 16, color: '#666' }}>Loading file...</div>;
}

function DefaultError({ error }: { error: Error }) {
  return (
    <div style={{ padding: 16, color: '#c00' }}>
      Failed to load file: {error.message}
    </div>
  );
}

export interface PdfRendererProps
  extends Omit<CogniteFileViewerProps, 'source' | 'className' | 'style' | 'renderUnsupported'> {
  url?: string;
  pdfData?: Uint8Array;
  instanceId?: { space: string; externalId: string };
}

export function PdfRenderer(props: PdfRendererProps) {
  ensurePdfWorkerConfigured();

  const {
    url,
    pdfData,
    instanceId,
    client,
    showAnnotations = true,
    onAnnotationClick,
    onAnnotationHover,
    renderAnnotationTooltip,
    page: controlledPage,
    onPageChange,
    onDocumentLoad,
    width,
    rotation = 0,
    fitMode,
    onLoadProgress,
    renderLoading,
    renderError,
    renderOverlay,
  } = props;

  const {
    currentZoom,
    effectivePan,
    containerDims,
    viewportRef,
    cursor,
    handleMouseDown,
    handlePanChange,
  } = useViewport(props);

  const [internalPage, setInternalPage] = useState(1);
  const currentPage = controlledPage ?? internalPage;

  const handlePageChange = useCallback(
    (newPage: number) => {
      setInternalPage(newPage);
      onPageChange?.(newPage);
    },
    [onPageChange],
  );

  useEffect(() => {
    handlePanChange({ x: 0, y: 0 });
  }, [currentPage, handlePanChange]);

  const [pageDims, setPageDims] = useState({ width: 0, height: 0 });
  const pageObserverRef = useRef<ResizeObserver | null>(null);

  const pageWrapperRef = useCallback((node: HTMLDivElement | null) => {
    if (pageObserverRef.current) {
      pageObserverRef.current.disconnect();
      pageObserverRef.current = null;
    }
    if (node) {
      const measure = () => {
        const w = node.clientWidth;
        const h = node.clientHeight;
        setPageDims((prev) => (prev.width === w && prev.height === h ? prev : { width: w, height: h }));
      };
      const observer = new ResizeObserver(measure);
      observer.observe(node);
      measure();
      pageObserverRef.current = observer;
    }
  }, []);

  useEffect(() => {
    return () => {
      pageObserverRef.current?.disconnect();
      pageObserverRef.current = null;
    };
  }, []);

  const [pageNaturalSize, setPageNaturalSize] = useState<{ width: number; height: number } | null>(null);

  const handlePageLoadSuccess = useCallback((page: PageCallback) => {
    const { originalWidth: w, originalHeight: h } = page;
    if (w && h) setPageNaturalSize({ width: w, height: h });
  }, []);

  const baseWidth = computeBaseWidth(fitMode, width, containerDims, pageNaturalSize);

  const annotationsEnabled = showAnnotations && instanceId !== undefined;

  const { annotations } = useDocumentAnnotations(
    client,
    instanceId,
    currentPage,
    { enabled: annotationsEnabled },
  );

  const handleLoadSuccess = useCallback(
    ({ numPages }: { numPages: number }) => {
      onDocumentLoad?.({ numPages });
      if (currentPage > numPages) handlePageChange(1);
    },
    [onDocumentLoad, handlePageChange, currentPage],
  );

  const pdfFile = pdfData ?? url;
  const documentFile = useMemo(
    () => (pdfData ? { data: pdfData } : url),
    [pdfData, url],
  );
  const documentKey = useMemo(
    () => (url ?? (pdfData ? `pdf-data:${pdfData.byteLength}` : '')),
    [url, pdfData],
  );

  if (!pdfFile) {
    return renderError ? (
      renderError(new Error('No PDF source resolved'))
    ) : (
      <DefaultError error={new Error('No PDF source resolved')} />
    );
  }

  return (
    <div
      ref={viewportRef}
      style={{ overflow: currentZoom > 1 ? 'hidden' : 'auto', cursor, height: '100%' }}
      onMouseDown={handleMouseDown}
    >
      <Document
        key={documentKey}
        file={documentFile}
        onLoadSuccess={handleLoadSuccess}
        onLoadProgress={onLoadProgress}
        loading={renderLoading ? renderLoading() : <DefaultLoading />}
        error={
          renderError ? (
            renderError(PDF_LOAD_ERROR)
          ) : (
            <DefaultError error={PDF_LOAD_ERROR} />
          )
        }
      >
        <div
          ref={pageWrapperRef}
          style={{
            position: 'relative',
            display: 'inline-block',
            transform: effectivePan.x !== 0 || effectivePan.y !== 0
              ? `translate(${effectivePan.x}px, ${effectivePan.y}px)`
              : undefined,
          }}
        >
          <Page
            pageNumber={currentPage}
            width={baseWidth}
            scale={currentZoom}
            rotate={rotation}
            onLoadSuccess={handlePageLoadSuccess}
          />
          {annotationsEnabled && pageDims.width > 0 && annotations.length > 0 && (
            <DocumentAnnotationOverlay
              annotations={annotations}
              containerWidth={pageDims.width}
              containerHeight={pageDims.height}
              rotation={rotation}
              onAnnotationClick={onAnnotationClick}
              onAnnotationHover={onAnnotationHover}
              renderAnnotationTooltip={renderAnnotationTooltip}
            />
          )}
          {renderOverlay && pageDims.width > 0 && pageDims.height > 0 && pageNaturalSize && (
            renderOverlay({
              width: pageDims.width,
              height: pageDims.height,
              originalWidth: pageNaturalSize.width,
              originalHeight: pageNaturalSize.height,
              pageNumber: currentPage,
              rotation,
            })
          )}
        </div>
      </Document>
    </div>
  );
}
