import { act, fireEvent, renderHook } from '@testing-library/react';
import type { MouseEvent as ReactMouseEvent } from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { useEscapeKey, useResizablePanel } from './useResizablePanel';

describe(useResizablePanel.name, () => {
  beforeEach(() => {
    localStorage.clear();
    vi.spyOn(window, 'innerWidth', 'get').mockReturnValue(1200);
  });

  afterEach(() => {
    vi.restoreAllMocks();
    document.body.style.userSelect = '';
    document.body.style.cursor = '';
  });

  it('uses default width when storage is empty', () => {
    const { result } = renderHook(() =>
      useResizablePanel({ defaultWidth: 420, minWidth: 300, maxWidth: 700 }),
    );

    expect(result.current.width).toBe(420);
  });

  it('restores width from localStorage within bounds', () => {
    localStorage.setItem('panel-width', '900');

    const { result } = renderHook(() =>
      useResizablePanel({
        storageKey: 'panel-width',
        minWidth: 320,
        maxWidth: 800,
        defaultWidth: 480,
      }),
    );

    expect(result.current.width).toBe(800);
  });

  it('clamps setWidth and persists on change', () => {
    const { result } = renderHook(() =>
      useResizablePanel({
        storageKey: 'panel-width',
        minWidth: 320,
        maxWidth: 800,
        defaultWidth: 480,
      }),
    );

    act(() => {
      result.current.setWidth(1000);
    });

    expect(result.current.width).toBe(800);
    expect(localStorage.getItem('panel-width')).toBe('800');
  });

  it('resets to default width', () => {
    const { result } = renderHook(() =>
      useResizablePanel({ defaultWidth: 360, minWidth: 300, maxWidth: 700 }),
    );

    act(() => {
      result.current.setWidth(500);
      result.current.resetWidth();
    });

    expect(result.current.width).toBe(360);
  });

  it('resizeBy changes the width by a signed delta and clamps to the bounds', () => {
    const { result } = renderHook(() =>
      useResizablePanel({ defaultWidth: 400, minWidth: 300, maxWidth: 450 }),
    );

    act(() => {
      result.current.resizeBy(30);
    });
    expect(result.current.width).toBe(430);

    act(() => {
      result.current.resizeBy(100);
    });
    expect(result.current.width).toBe(450);

    act(() => {
      result.current.resizeBy(-500);
    });
    expect(result.current.width).toBe(300);
  });

  it('updates width while dragging from the left edge', () => {
    const { result } = renderHook(() =>
      useResizablePanel({
        minWidth: 280,
        maxWidth: 560,
        defaultWidth: 360,
        resizeFrom: 'left',
      }),
    );

    act(() => {
      result.current.startResize({
        preventDefault: vi.fn(),
      } as unknown as ReactMouseEvent);
    });

    act(() => {
      fireEvent.mouseMove(document, { clientX: 900 });
    });

    expect(result.current.width).toBe(300);

    act(() => {
      fireEvent.mouseUp(document);
    });

    expect(result.current.isResizing).toBe(false);
    expect(document.body.style.userSelect).toBe('');
  });
});

describe(useEscapeKey.name, () => {
  it('calls onClose when Escape is pressed while open', () => {
    const onClose = vi.fn();

    renderHook(() => useEscapeKey(true, onClose));

    act(() => {
      fireEvent.keyDown(document, { key: 'Escape' });
    });

    expect(onClose).toHaveBeenCalledOnce();
  });

  it('ignores Escape when panel is closed', () => {
    const onClose = vi.fn();

    renderHook(() => useEscapeKey(false, onClose));

    window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' }));
    expect(onClose).not.toHaveBeenCalled();
  });
});
