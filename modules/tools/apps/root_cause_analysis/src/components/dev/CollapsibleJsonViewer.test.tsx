import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';

import { CollapsibleJsonViewer } from '@/components/dev/CollapsibleJsonViewer';

const sampleValue = [
  {
    role: 'user',
    content: { type: 'text', text: 'Find evidence' },
  },
  {
    role: 'agent',
    content: { type: 'text', text: '{"files":[]}' },
  },
];

describe(CollapsibleJsonViewer.name, () => {
  it('renders expandable collection labels', () => {
    render(<CollapsibleJsonViewer value={sampleValue} />);

    expect(screen.getByText('Array(2)')).toBeInTheDocument();
    expect(screen.getByText(/Find evidence/)).toBeInTheDocument();
  });

  it('collapses and expands nested nodes', async () => {
    const user = userEvent.setup();
    render(<CollapsibleJsonViewer value={sampleValue} />);

    expect(screen.getByText(/Find evidence/)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /collapse all/i }));
    expect(screen.queryByText(/Find evidence/)).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /expand all/i }));
    expect(screen.getByText(/Find evidence/)).toBeInTheDocument();
  });

  it('toggles a single node', async () => {
    const user = userEvent.setup();
    render(<CollapsibleJsonViewer value={sampleValue} />);

    const rootToggle = screen.getByRole('button', { name: /array\(2\)/i });
    await user.click(rootToggle);
    expect(screen.queryByText(/Find evidence/)).not.toBeInTheDocument();

    await user.click(rootToggle);
    expect(screen.getByText(/Find evidence/)).toBeInTheDocument();
  });
});
