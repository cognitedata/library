import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { AssetResolvingBadge, SelectionDetailBadge } from './SelectionDetailBadge';

function findBadgeContaining(text: string): HTMLElement {
  let current: HTMLElement | null = screen.getByText(text);
  while (current && !current.className.includes('h-auto')) {
    current = current.parentElement;
  }
  if (!current) {
    throw new Error(`Badge containing "${text}" not found`);
  }
  return current;
}

describe(SelectionDetailBadge.name, () => {
  it('shows label and detail on separate lines without clipping', () => {
    render(
      <SelectionDetailBadge
        label="23-1ST STAGE COMPRESSOR-PH"
        detail="WMT:23-1ST STAGE COMPRESSOR-PH"
      />,
    );

    const badge = findBadgeContaining('23-1ST STAGE COMPRESSOR-PH');
    expect(badge).toHaveClass('h-auto', 'overflow-visible', 'whitespace-normal');

    const detail = screen.getByText('WMT:23-1ST STAGE COMPRESSOR-PH');
    expect(detail).toHaveClass('text-xs', 'text-muted-foreground');
  });

  it('applies config-driven chip colors when kind is set', () => {
    render(
      <SelectionDetailBadge
        kind="notification"
        label="Vibration alarm"
        detail="notif-001"
      />,
    );

    const badge = findBadgeContaining('Vibration alarm');
    expect(badge.className).toContain('violet');
    expect(badge.className).toContain('text-foreground');
  });

  it('renders a config-driven clear action when onClear is provided', () => {
    const onClear = vi.fn();

    render(
      <SelectionDetailBadge
        kind="asset"
        label="Primary pump"
        detail="pump-001"
        onClear={onClear}
      />,
    );

    screen.getByRole('button', { name: 'Clear selected asset' }).click();
    expect(onClear).toHaveBeenCalledOnce();

    const chip = findBadgeContaining('Primary pump');
    expect(chip).toContainElement(screen.getByRole('button', { name: 'Clear selected asset' }));
  });

  it('renders a full-width chip with clear action', () => {
    const onClear = vi.fn();

    render(
      <SelectionDetailBadge
        kind="asset"
        label="G2528"
        detail="PUMP, PRETREATER CHARGE"
        subDetail="pump-001"
        fullWidth
        onClear={onClear}
      />,
    );

    const chip = screen.getByText('G2528').closest('.flex.w-full');
    expect(chip).toBeInTheDocument();
    expect(chip).toHaveClass('w-full');
    expect(chip).toContainElement(screen.getByRole('button', { name: 'Clear selected asset' }));
  });
});

describe(AssetResolvingBadge.name, () => {
  it('uses auto height so resolving text is not clipped', () => {
    render(<AssetResolvingBadge />);

    const badge = findBadgeContaining('Resolving linked asset…');
    expect(badge).toHaveClass('h-auto', 'overflow-visible');
  });
});
