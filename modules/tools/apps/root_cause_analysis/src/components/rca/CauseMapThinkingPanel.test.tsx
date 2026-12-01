/**
 * Tests for CauseMapThinkingPanel and Iso14224Header
 */

import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

// ---------------------------------------------------------------------------
// Import component under test AFTER all vi.mock calls
// ---------------------------------------------------------------------------

import {
  CauseMapThinkingPanel,
  Iso14224Header,
} from './CauseMapThinkingPanel';

import type { CauseMapLevel } from '@/stores/causeMapStore';

// ---------------------------------------------------------------------------
// Module mocks — all factories are self-contained (no outer-scope references)
// ---------------------------------------------------------------------------

vi.mock('@/components/rca/AgentResolvingLoader', () => ({
  AgentResolvingLoaderCompact: () => (
    <div data-testid="agent-resolving-loader-compact" />
  ),
}));

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

function makeLevel(overrides: Partial<CauseMapLevel> = {}): CauseMapLevel {
  return {
    name: 'Failure Mode',
    evaluations: [
      { key: 'e1', label: 'Overload', relevant: true, reason: 'High load detected' },
    ],
    selectedKey: 'e1',
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe(CauseMapThinkingPanel.name, () => {
  it('renders without crashing with empty levels (isLoading: true, variant: live)', () => {
    // Arrange / Act
    const { container } = render(
      <CauseMapThinkingPanel
        variant="live"
        levels={[]}
        isLoading={true}
        rcaAgentRunning={false}
      />,
    );

    // Assert
    expect(container.firstChild).not.toBeNull();
  });

  it('renders all five ISO 14224 section titles', () => {
    // Arrange / Act
    render(
      <CauseMapThinkingPanel
        variant="live"
        levels={[]}
        isLoading={false}
        rcaAgentRunning={false}
      />,
    );

    // Assert — all five section headings are visible
    expect(screen.getByText('Equipment Class')).toBeDefined();
    expect(screen.getByText('Failure Mode')).toBeDefined();
    expect(screen.getByText('Failure Mechanism')).toBeDefined();
    expect(screen.getByText('Root Cause Category')).toBeDefined();
    expect(screen.getByText('Root Cause')).toBeDefined();
  });

  it('renders with inspect variant and a level showing the selected label', () => {
    // Arrange
    const level = makeLevel({ name: 'Equipment Class', selectedKey: 'e1' });

    // Act
    render(
      <CauseMapThinkingPanel
        variant="inspect"
        levels={[level]}
        isLoading={false}
        rcaAgentRunning={false}
      />,
    );

    // Assert — the chosen evaluation label is shown
    expect(screen.getByText('Overload')).toBeDefined();
  });
});

describe(Iso14224Header.name, () => {
  it('renders the ISO 14224 Cause Map heading', () => {
    // Arrange / Act
    render(<Iso14224Header />);

    // Assert
    expect(screen.getByText('ISO 14224 Cause Map')).toBeDefined();
  });

  it('does not render a close button when onClose is not provided', () => {
    // Arrange / Act
    render(<Iso14224Header />);

    // Assert
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('renders a close button when onClose is provided', () => {
    // Arrange
    const onClose = vi.fn();

    // Act
    render(<Iso14224Header onClose={onClose} />);

    // Assert
    expect(screen.getByRole('button')).toBeDefined();
  });
});
