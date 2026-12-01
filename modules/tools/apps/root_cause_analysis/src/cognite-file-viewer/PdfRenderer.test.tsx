import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { useState, useEffect } from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';

import { PdfRenderer } from './PdfRenderer';

// Mock react-pdf
vi.mock('react-pdf', () => {
  return {
    pdfjs: {
      GlobalWorkerOptions: {
        workerSrc: '',
      },
    },
    Document: ({ children, onLoadSuccess, file, loading }: { children?: React.ReactNode; onLoadSuccess?: (info: { numPages: number }) => void; file?: unknown; loading?: React.ReactNode }) => {
      const [isLoaded, setIsLoaded] = useState(false);
      useEffect(() => {
        const timer = setTimeout(() => {
          onLoadSuccess?.({ numPages: 10 });
          setIsLoaded(true);
        }, 0);
        return () => clearTimeout(timer);
      }, [onLoadSuccess]);

      return (
        <div data-testid="mock-pdf-document" data-file={typeof file === 'string' ? file : 'bytes'}>
          {!isLoaded && loading}
          {children}
        </div>
      );
    },
    Page: ({ pageNumber, width, scale, rotate, onLoadSuccess }: { pageNumber: number; width?: number; scale?: number; rotate?: number; onLoadSuccess?: (info: { originalWidth: number; originalHeight: number }) => void }) => {
      useEffect(() => {
        const timer = setTimeout(() => {
          onLoadSuccess?.({ originalWidth: 800, originalHeight: 600 });
        }, 0);
        return () => clearTimeout(timer);
      }, [onLoadSuccess]);

      return (
        <div
          data-testid="mock-pdf-page"
          data-page={pageNumber}
          data-width={width}
          data-scale={scale}
          data-rotate={rotate}
        />
      );
    },
  };
});

// Mock hooks
vi.mock('./useViewport', () => ({
  useViewport: vi.fn(() => ({
    currentZoom: 1.2,
    effectivePan: { x: 5, y: 15 },
    containerDims: { width: 1024, height: 768 },
    viewportRef: () => {},
    cursor: 'grab',
    handleMouseDown: vi.fn(),
    handleZoomChange: vi.fn(),
    handlePanChange: vi.fn(),
  })),
  computeBaseWidth: vi.fn(() => 750),
}));

vi.mock('./useDocumentAnnotations', () => ({
  useDocumentAnnotations: vi.fn(() => ({
    annotations: [
      {
        id: 'ann-1',
        x: 0.1,
        y: 0.2,
        width: 0.3,
        height: 0.4,
        page: 1,
        resourceType: 'asset',
        linkedResource: { space: 'test-space', externalId: 'pump-1' },
        text: 'PUMP-001',
        annotationType: 'diagrams.AssetLink',
      },
    ],
    isLoading: false,
    error: null,
  })),
}));

// Mock ResizeObserver globally
class MockResizeObserver {
  private callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.callback = callback;
  }

  observe(element: Element) {
    // Instantly invoke the callback to simulate resize/layout event
    setTimeout(() => {
      this.callback(
        [
          {
            target: element,
            contentRect: {
              width: 800,
              height: 600,
              top: 0,
              left: 0,
              right: 800,
              bottom: 600,
              x: 0,
              y: 0,
              toJSON: () => {},
            },
            borderBoxSize: [],
            contentBoxSize: [],
            devicePixelContentBoxSize: [],
          },
        ],
        this as unknown as ResizeObserver,
      );
    }, 0);
  }

  unobserve() {}
  disconnect() {}
}

describe(PdfRenderer.name, () => {
  let originalClientWidth: PropertyDescriptor | undefined;
  let originalClientHeight: PropertyDescriptor | undefined;

  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal('ResizeObserver', MockResizeObserver);

    // Stub clientWidth and clientHeight on HTMLDivElement prototype
    originalClientWidth = Object.getOwnPropertyDescriptor(window.HTMLDivElement.prototype, 'clientWidth');
    originalClientHeight = Object.getOwnPropertyDescriptor(window.HTMLDivElement.prototype, 'clientHeight');

    Object.defineProperty(window.HTMLDivElement.prototype, 'clientWidth', {
      value: 800,
      configurable: true,
    });
    Object.defineProperty(window.HTMLDivElement.prototype, 'clientHeight', {
      value: 600,
      configurable: true,
    });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    if (originalClientWidth) {
      Object.defineProperty(window.HTMLDivElement.prototype, 'clientWidth', originalClientWidth);
    } else {
      delete (window.HTMLDivElement.prototype as unknown as Record<string, unknown>).clientWidth;
    }
    if (originalClientHeight) {
      Object.defineProperty(window.HTMLDivElement.prototype, 'clientHeight', originalClientHeight);
    } else {
      delete (window.HTMLDivElement.prototype as unknown as Record<string, unknown>).clientHeight;
    }
  });

  it('renders loading view initially', () => {
    render(<PdfRenderer url="https://cdf.test/file.pdf" />);
    expect(screen.getByText('Loading file...')).toBeInTheDocument();
  });

  it('renders custom loading view if provided', () => {
    render(
      <PdfRenderer
        url="https://cdf.test/file.pdf"
        renderLoading={() => <div data-testid="custom-pdf-loader">Custom Loading PDF</div>}
      />,
    );
    expect(screen.getByTestId('custom-pdf-loader')).toBeInTheDocument();
  });

  it('renders Document and Page with correct parameters after success', async () => {
    const handleDocumentLoad = vi.fn();
    render(
      <PdfRenderer
        url="https://cdf.test/file.pdf"
        onDocumentLoad={handleDocumentLoad}
        page={2}
        rotation={90}
      />,
    );

    // Wait for pdf-renderer to finish rendering mock document and page
    await waitFor(() => {
      expect(screen.getByTestId('mock-pdf-document')).toBeInTheDocument();
    });

    const page = screen.getByTestId('mock-pdf-page');
    expect(page).toBeInTheDocument();
    expect(page).toHaveAttribute('data-page', '2');
    expect(page).toHaveAttribute('data-width', '750');
    expect(page).toHaveAttribute('data-scale', '1.2');
    expect(page).toHaveAttribute('data-rotate', '90');

    expect(handleDocumentLoad).toHaveBeenCalledWith({ numPages: 10 });
  });

  it('renders custom overlay if provided', async () => {
    const renderOverlay = vi.fn(({ width, height }) => (
      <div data-testid="custom-overlay" style={{ width, height }}>
        My Custom Overlay
      </div>
    ));

    render(<PdfRenderer url="https://cdf.test/file.pdf" renderOverlay={renderOverlay} />);

    await waitFor(() => {
      expect(screen.getByTestId('custom-overlay')).toBeInTheDocument();
    });

    expect(renderOverlay).toHaveBeenCalledWith(
      expect.objectContaining({
        width: 800,
        height: 600,
        originalWidth: 800,
        originalHeight: 600,
        pageNumber: 1,
        rotation: 0,
      }),
    );
  });

  it('renders annotations overlay if showAnnotations and instanceId are present', async () => {
    const onAnnotationClick = vi.fn();
    const onAnnotationHover = vi.fn();

    render(
      <PdfRenderer
        url="https://cdf.test/file.pdf"
        instanceId={{ space: 'assets', externalId: 'pump-01' }}
        showAnnotations={true}
        onAnnotationClick={onAnnotationClick}
        onAnnotationHover={onAnnotationHover}
      />,
    );

    // Wait for mock-pdf-page to load and trigger dimension callback
    await waitFor(() => {
      expect(screen.getByTestId('mock-pdf-page')).toBeInTheDocument();
    });

    // The document annotation overlay uses an SVG with rects
    // Let's assert that there is a rect element inside
    const titleNode = await screen.findByText('PUMP-001');
    expect(titleNode).toBeInTheDocument();

    const rect = titleNode.parentElement!;
    expect(rect.tagName.toLowerCase()).toBe('rect');

    // Trigger click on rect
    fireEvent.click(rect);
    expect(onAnnotationClick).toHaveBeenCalledWith(
      expect.objectContaining({
        id: 'ann-1',
        text: 'PUMP-001',
      }),
    );
  });

  it('does not render annotations overlay if showAnnotations is false', async () => {
    render(
      <PdfRenderer
        url="https://cdf.test/file.pdf"
        instanceId={{ space: 'assets', externalId: 'pump-01' }}
        showAnnotations={false}
      />,
    );

    await waitFor(() => {
      expect(screen.getByTestId('mock-pdf-page')).toBeInTheDocument();
    });

    expect(screen.queryByTitle('PUMP-001')).not.toBeInTheDocument();
  });
});
