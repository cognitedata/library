import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { ErrorBoundary } from 'react-error-boundary';
import { describe, expect, it, vi } from 'vitest';

import { AppErrorFallback } from '@/components/layout/AppErrorFallback';

function ThrowingChild(): never {
  throw new Error('render failed');
}

describe(AppErrorFallback.name, () => {
  it('renders the error message and retries via resetErrorBoundary', async () => {
    const user = userEvent.setup();
    const onReset = vi.fn();
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {});

    render(
      <ErrorBoundary FallbackComponent={AppErrorFallback} onReset={onReset}>
        <ThrowingChild />
      </ErrorBoundary>,
    );

    expect(screen.getByRole('alert')).toBeInTheDocument();
    expect(screen.getByText('Something went wrong')).toBeInTheDocument();
    expect(screen.getByText('render failed')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Try again' }));

    expect(onReset).toHaveBeenCalledTimes(1);
    consoleError.mockRestore();
  });
});
