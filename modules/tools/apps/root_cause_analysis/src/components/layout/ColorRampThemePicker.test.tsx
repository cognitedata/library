import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { ComponentType, ReactNode } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { ColorRampThemePicker } from './ColorRampThemePicker';

import { ColorRampThemeProvider } from '@/contexts/ColorRampThemeProvider';
import type { ColorRampId } from '@/lib/colorRampTheme';

function createWrapper(initialRampId: ColorRampId = 'fjord') {
  const applyColorRampToDocument = vi.fn();
  const persistColorRampId = vi.fn();

  const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
    <ColorRampThemeProvider
      deps={{
        bootstrapColorRampTheme: () => initialRampId,
        applyColorRampToDocument,
        persistColorRampId,
      }}
    >
      {children}
    </ColorRampThemeProvider>
  );

  return { Wrapper, applyColorRampToDocument, persistColorRampId };
}

describe(ColorRampThemePicker.name, () => {
  it('renders the theme picker trigger', () => {
    const { Wrapper } = createWrapper();
    render(<ColorRampThemePicker />, { wrapper: Wrapper });

    expect(screen.getByRole('button', { name: 'Color theme: Fjord' })).toBeInTheDocument();
  });

  it('persists a newly selected ramp theme', async () => {
    const user = userEvent.setup();
    const { Wrapper, applyColorRampToDocument, persistColorRampId } = createWrapper();

    render(<ColorRampThemePicker />, { wrapper: Wrapper });

    await user.click(screen.getByRole('button', { name: 'Color theme: Fjord' }));
    await user.click(screen.getByRole('menuitemradio', { name: /Nordic/i }));

    expect(applyColorRampToDocument).toHaveBeenCalledWith('nordic');
    expect(persistColorRampId).toHaveBeenCalledWith('nordic');
  });
});
