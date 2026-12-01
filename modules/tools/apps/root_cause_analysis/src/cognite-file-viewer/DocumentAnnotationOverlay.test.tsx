import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { DocumentAnnotationOverlay } from './DocumentAnnotationOverlay';
import type { DocumentAnnotation } from './types';

const pump: DocumentAnnotation = {
  id: 'a1',
  x: 0.1,
  y: 0.2,
  width: 0.3,
  height: 0.1,
  page: 1,
  resourceType: 'asset',
  text: 'P-101',
  annotationType: 'diagrams.AssetLink',
};
const valve: DocumentAnnotation = { ...pump, id: 'a2', x: 0.5, text: undefined, resourceType: 'file' };

function renderOverlay(props: Partial<React.ComponentProps<typeof DocumentAnnotationOverlay>> = {}) {
  return render(
    <DocumentAnnotationOverlay
      annotations={[pump, valve]}
      containerWidth={1000}
      containerHeight={500}
      {...props}
    />,
  );
}

describe(DocumentAnnotationOverlay.name, () => {
  it('renders nothing without annotations or a measured page', () => {
    const { container } = renderOverlay({ annotations: [] });
    expect(container).toBeEmptyDOMElement();

    const unmeasured = renderOverlay({ containerWidth: 0 });
    expect(unmeasured.container).toBeEmptyDOMElement();
  });

  it('renders each annotation as a labelled button at its pixel position', () => {
    renderOverlay();

    const named = screen.getByRole('button', { name: 'P-101' });
    expect(named).toHaveStyle({ left: '100px', top: '100px', width: '300px', height: '50px' });
    expect(screen.getByRole('button', { name: 'file annotation' })).toBeInTheDocument();
  });

  it('calls onAnnotationClick from a click and from the keyboard without bubbling', async () => {
    const user = userEvent.setup();
    const onAnnotationClick = vi.fn();
    const onOuterClick = vi.fn();
    render(
      <DocumentAnnotationOverlay
        annotations={[pump]}
        containerWidth={1000}
        containerHeight={500}
        onAnnotationClick={onAnnotationClick}
      />,
    );
    document.body.addEventListener('click', onOuterClick);

    await user.click(screen.getByRole('button', { name: 'P-101' }));
    screen.getByRole('button', { name: 'P-101' }).focus();
    await user.keyboard('{Enter}');

    expect(onAnnotationClick).toHaveBeenCalledTimes(2);
    expect(onAnnotationClick).toHaveBeenCalledWith(pump);
    document.body.removeEventListener('click', onOuterClick);
    expect(onOuterClick).not.toHaveBeenCalled();
  });

  it('reports hover and focus the same way', () => {
    const onAnnotationHover = vi.fn();
    renderOverlay({ onAnnotationHover });
    const button = screen.getByRole('button', { name: 'P-101' });

    fireEvent.mouseEnter(button);
    fireEvent.mouseLeave(button);
    fireEvent.focus(button);
    fireEvent.blur(button);

    expect(onAnnotationHover.mock.calls).toEqual([[pump], [null], [pump], [null]]);
  });

  it('renders the custom tooltip for the focused annotation', () => {
    const renderAnnotationTooltip = vi.fn(() => <div>Tooltip body</div>);
    renderOverlay({ renderAnnotationTooltip });

    expect(screen.queryByText('Tooltip body')).not.toBeInTheDocument();
    fireEvent.focus(screen.getByRole('button', { name: 'P-101' }));

    expect(screen.getByText('Tooltip body')).toBeInTheDocument();
    expect(renderAnnotationTooltip).toHaveBeenLastCalledWith(pump, { x: 100, y: 100, width: 300, height: 50 });
  });
});
