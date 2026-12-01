import type React from 'react';
import { lazy, Suspense, useState, useEffect, useRef, useCallback } from 'react';

import { decodeTiffFirstPage } from './decodeTiff';
import { loadPdfRendererModule } from './loadPdfRenderer';
import { getViewerType, isTiffMimeType } from './mimeTypes';
import { OutlookMessageRenderer } from './OutlookMessageRenderer';
import type { CogniteFileViewerProps } from './types';
import { useFileResolver } from './useFileResolver';
import { useViewport, computeBaseWidth } from './useViewport';

const LazyPdfRenderer = lazy(() =>
  loadPdfRendererModule().then((module) => ({ default: module.PdfRenderer })),
);

// ============================================================================
// Sub-renderers
// ============================================================================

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

function DefaultUnsupported({ mimeType }: { mimeType: string | undefined }) {
  return (
    <div style={{ padding: 16, color: '#666' }}>
      Unsupported file type{mimeType ? `: ${mimeType}` : ''}
    </div>
  );
}

// ---------- Shared image fetch hook (matches Fusion: downloadlink → blob) ----------

interface ImageDisplayState {
  displayUrl: string | null;
  naturalSize: { width: number; height: number } | null;
  error: Error | null;
}

function useImageDisplay(url: string, mimeType: string): ImageDisplayState {
  const isTiff = isTiffMimeType(mimeType);
  const [state, setState] = useState<ImageDisplayState>({
    displayUrl: null,
    naturalSize: null,
    error: null,
  });
  const objectUrlRef = useRef<string | null>(null);
  const [prevInput, setPrevInput] = useState({ url, isTiff });

  if (url !== prevInput.url || isTiff !== prevInput.isTiff) {
    setPrevInput({ url, isTiff });
    setState({ displayUrl: null, naturalSize: null, error: null });
  }

  useEffect(() => {
    let cancelled = false;

    fetch(url)
      .then((res) => {
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return res.blob();
      })
      .then(async (blob) => {
        if (cancelled) return;

        if (isTiff) {
          const decoded = await decodeTiffFirstPage(blob);
          if (cancelled) return;
          setState({
            displayUrl: decoded.dataUrl,
            naturalSize: { width: decoded.width, height: decoded.height },
            error: null,
          });
          return;
        }

        const objectUrl = URL.createObjectURL(blob);
        objectUrlRef.current = objectUrl;
        setState({ displayUrl: objectUrl, naturalSize: null, error: null });
      })
      .catch((err) => {
        if (!cancelled) {
          setState({
            displayUrl: null,
            naturalSize: null,
            error: err instanceof Error ? err : new Error(String(err)),
          });
        }
      });

    return () => {
      cancelled = true;
      if (objectUrlRef.current) {
        URL.revokeObjectURL(objectUrlRef.current);
        objectUrlRef.current = null;
      }
    };
  }, [url, isTiff]);

  return state;
}

// ---------- Image ----------

interface ImageRendererProps
  extends Omit<CogniteFileViewerProps, 'source' | 'client' | 'className' | 'style'> {
  url: string;
  mimeType: string;
}

function ImageRenderer(props: ImageRendererProps) {
  const {
    url,
    mimeType,
    rotation = 0,
    fitMode,
    width: explicitWidth,
    renderLoading,
    renderError,
    renderOverlay,
  } = props;
  const { currentZoom, effectivePan, containerDims, viewportRef, cursor } =
    useViewport(props);

  const { displayUrl, naturalSize: decodedSize, error } = useImageDisplay(url, mimeType);
  const [measuredSize, setMeasuredSize] = useState<{ width: number; height: number } | null>(null);
  const [loadError, setLoadError] = useState<Error | null>(null);
  const [prevUrl, setPrevUrl] = useState(url);

  if (url !== prevUrl) {
    setPrevUrl(url);
    setMeasuredSize(null);
    setLoadError(null);
  }

  const naturalSize = decodedSize ?? measuredSize;

  const handleLoad = useCallback((e: React.SyntheticEvent<HTMLImageElement>) => {
    setMeasuredSize({
      width: e.currentTarget.naturalWidth,
      height: e.currentTarget.naturalHeight,
    });
  }, []);

  const handleImageError = useCallback(() => {
    setLoadError(new Error('Failed to decode image for preview'));
  }, []);

  const displayError = error ?? loadError;
  if (displayError) {
    return renderError ? renderError(displayError) : <DefaultError error={displayError} />;
  }
  if (!displayUrl) return renderLoading ? renderLoading() : <DefaultLoading />;

  const baseWidth = computeBaseWidth(fitMode, explicitWidth, containerDims, naturalSize);
  const imgWidth = baseWidth ?? naturalSize?.width;

  // Until we know image dimensions, render hidden to measure
  if (!imgWidth || !naturalSize) {
    return (
      <div ref={viewportRef} style={{ overflow: 'hidden' }}>
        {renderLoading ? renderLoading() : <DefaultLoading />}
        <img
          src={displayUrl}
          alt=""
          style={{ position: 'absolute', visibility: 'hidden', pointerEvents: 'none' }}
          onLoad={handleLoad}
          onError={handleImageError}
        />
      </div>
    );
  }

  const imgHeight = imgWidth * (naturalSize.height / naturalSize.width);
  const isSwapped = rotation === 90 || rotation === 270;
  const visualW = (isSwapped ? imgHeight : imgWidth) * currentZoom;
  const visualH = (isSwapped ? imgWidth : imgHeight) * currentZoom;

  return (
    <div ref={viewportRef} style={{ overflow: currentZoom > 1 ? 'hidden' : 'auto', cursor }}>
      <div
        style={{
          display: 'inline-block',
          transform:
            effectivePan.x !== 0 || effectivePan.y !== 0
              ? `translate(${effectivePan.x}px, ${effectivePan.y}px)`
              : undefined,
        }}
      >
        <div style={{ width: visualW, height: visualH, position: 'relative' }}>
          <img
            src={displayUrl}
            alt=""
            style={{
              position: 'absolute',
              width: imgWidth * currentZoom,
              top: '50%',
              left: '50%',
              transform: `translate(-50%, -50%) rotate(${rotation}deg)`,
            }}
            onLoad={handleLoad}
            onError={handleImageError}
          />
          {renderOverlay && naturalSize && (
            renderOverlay({
              width: visualW,
              height: visualH,
              originalWidth: naturalSize.width,
              originalHeight: naturalSize.height,
              pageNumber: 1,
              rotation,
            })
          )}
        </div>
      </div>
    </div>
  );
}

// ---------- Text ----------

function TextRenderer({ url }: { url: string }) {
  const [content, setContent] = useState<string | null>(null);
  const [error, setError] = useState<Error | null>(null);

  useEffect(() => {
    let cancelled = false;
    fetch(url)
      .then((res) => {
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return res.text();
      })
      .then((text) => {
        if (!cancelled) setContent(text);
      })
      .catch((err) => {
        if (!cancelled) setError(err instanceof Error ? err : new Error(String(err)));
      });
    return () => {
      cancelled = true;
    };
  }, [url]);

  if (error) return <DefaultError error={error} />;
  if (content === null) return <DefaultLoading />;

  return (
    <pre
      style={{
        margin: 0,
        padding: 16,
        overflow: 'auto',
        whiteSpace: 'pre-wrap',
        wordBreak: 'break-word',
        fontSize: 13,
        lineHeight: 1.5,
        fontFamily: 'monospace',
      }}
    >
      {content}
    </pre>
  );
}

// ============================================================================
// Main Component
// ============================================================================

export const CogniteFileViewer: React.FC<CogniteFileViewerProps> = (props) => {
  const {
    source,
    client,
    renderLoading,
    renderError,
    renderUnsupported,
    className,
    style,
  } = props;

  const {
    url,
    pdfData,
    mimeType,
    instanceId,
    isLoading,
    error,
  } = useFileResolver(source, client);

  const viewerType = getViewerType(mimeType);
  const rotation = props.rotation ?? 0;

  // -- Loading (keep showing resolved content while re-fetching) --
  if (isLoading && !url && !pdfData) {
    return (
      <div className={className} style={style}>
        {renderLoading ? renderLoading() : <DefaultLoading />}
      </div>
    );
  }

  // -- Error --
  if (error || (!url && !pdfData)) {
    return (
      <div className={className} style={style}>
        {renderError
          ? renderError(error ?? new Error('No URL resolved'))
          : <DefaultError error={error ?? new Error('No URL resolved')} />}
      </div>
    );
  }

  // -- Render by type --
  const renderContent = () => {
    const missingUrl = renderError ? (
      renderError(new Error('No URL resolved'))
    ) : (
      <DefaultError error={new Error('No URL resolved')} />
    );
    switch (viewerType) {
      case 'pdf':
        return (
          <Suspense fallback={renderLoading ? renderLoading() : <DefaultLoading />}>
            <LazyPdfRenderer
              {...props}
              url={url}
              pdfData={pdfData}
              instanceId={instanceId}
              rotation={rotation}
            />
          </Suspense>
        );
      case 'image':
        return url ? (
          <ImageRenderer {...props} url={url} mimeType={mimeType ?? ''} rotation={rotation} />
        ) : (
          missingUrl
        );
      case 'text':
        return url ? <TextRenderer url={url} /> : missingUrl;
      case 'email':
        return url ? (
          <OutlookMessageRenderer
            url={url}
            renderLoading={renderLoading}
            renderError={renderError}
          />
        ) : (
          missingUrl
        );
      default:
        return renderUnsupported ? renderUnsupported(mimeType) : <DefaultUnsupported mimeType={mimeType} />;
    }
  };

  return (
    <div className={className} style={style}>
      {renderContent()}
    </div>
  );
};
