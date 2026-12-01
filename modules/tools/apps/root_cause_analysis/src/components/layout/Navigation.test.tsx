import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { Navigation } from './Navigation';

import { ColorRampThemeProvider } from '@/contexts/ColorRampThemeProvider';
import { useNavigation } from '@/hooks/useNavigation';
import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { createMockNavigation } from '@/test/createMockNavigation';


const mockResetFlow = vi.fn();

function renderNavigation() {
  return render(
    <ColorRampThemeProvider deps={{ bootstrapColorRampTheme: () => 'fjord' }}>
      <Navigation />
    </ColorRampThemeProvider>,
  );
}

vi.mock('@/hooks/useNavigation', () => ({
  useNavigation: vi.fn(() =>
    createMockNavigation({
      resetFlow: mockResetFlow,
      currentPage: 'equipment-overview',
      problemDescription: 'Test',
      activeSessionKey: null,
      investigationEvidenceCache: {},
      rcaCache: {},
    }),
  ),
}));

const mockUseNavigation = vi.mocked(useNavigation);

describe(Navigation.name, () => {
  beforeEach(() => {
    mockResetFlow.mockClear();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        resetFlow: mockResetFlow,
        currentPage: 'equipment-overview',
        problemDescription: 'Test',
        activeSessionKey: null,
        investigationEvidenceCache: {},
        rcaCache: {},
      }),
    );
  });

  it('renders generic branding from config', () => {
    renderNavigation();
    expect(screen.getByRole('img', { name: 'Cognite' })).toBeInTheDocument();
    expect(screen.getByText('Asset RCA')).toBeInTheDocument();
    expect(screen.getByText('Root cause analysis for industrial assets')).toBeInTheDocument();
  });

  it('calls resetFlow when header is clicked without saved progress', async () => {
    const user = userEvent.setup();
    renderNavigation();
    await user.click(screen.getByRole('button', { name: /Asset RCA/i }));
    expect(mockResetFlow).toHaveBeenCalledOnce();
  });

  it('asks for confirmation before resetting when investigation progress exists', async () => {
    const user = userEvent.setup();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        resetFlow: mockResetFlow,
        currentPage: 'equipment-overview',
        activeSessionKey: 'session-1',
        investigationEvidenceCache: { 'session-1': createEmptyParsedEvidence() },
        rcaCache: {},
      }),
    );

    renderNavigation();
    await user.click(screen.getByRole('button', { name: /Asset RCA/i }));

    expect(mockResetFlow).not.toHaveBeenCalled();
    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText(/saved evidence or analysis/i)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Continue' }));
    expect(mockResetFlow).toHaveBeenCalledOnce();
  });
});
