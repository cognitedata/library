import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { ResizeHandle } from './ResizeHandle';

function renderHandle(edge: 'left' | 'right') {
  const onMouseDown = vi.fn();
  const onResizeBy = vi.fn();
  render(
    <ResizeHandle
      label="Resize panel"
      edge={edge}
      isResizing={false}
      onMouseDown={onMouseDown}
      onResizeBy={onResizeBy}
    />,
  );
  return { handle: screen.getByRole('button', { name: 'Resize panel' }), onMouseDown, onResizeBy };
}

describe(ResizeHandle.name, () => {
  it('starts a drag on mouse down', () => {
    const { handle, onMouseDown } = renderHandle('left');

    fireEvent.mouseDown(handle);

    expect(onMouseDown).toHaveBeenCalledTimes(1);
  });

  it('widens a panel whose handle is on its left edge with ArrowLeft and narrows it with ArrowRight', () => {
    const { handle, onResizeBy } = renderHandle('left');

    fireEvent.keyDown(handle, { key: 'ArrowLeft' });
    fireEvent.keyDown(handle, { key: 'ArrowRight' });

    expect(onResizeBy.mock.calls).toEqual([[16], [-16]]);
  });

  it('widens a panel whose handle is on its right edge with ArrowRight and narrows it with ArrowLeft', () => {
    const { handle, onResizeBy } = renderHandle('right');

    fireEvent.keyDown(handle, { key: 'ArrowRight' });
    fireEvent.keyDown(handle, { key: 'ArrowLeft' });

    expect(onResizeBy.mock.calls).toEqual([[16], [-16]]);
  });

  it('ignores other keys', () => {
    const { handle, onResizeBy } = renderHandle('left');

    fireEvent.keyDown(handle, { key: 'a' });

    expect(onResizeBy).not.toHaveBeenCalled();
  });
});
