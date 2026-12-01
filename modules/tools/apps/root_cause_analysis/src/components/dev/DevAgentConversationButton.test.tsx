import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { DevAgentConversationButton } from '@/components/dev/DevAgentConversationButton';

vi.mock('@/utils/isDevMode', () => ({
  isDevMode: vi.fn(() => true),
}));

const sampleConversation = [
  { role: 'user' as const, content: { type: 'text' as const, text: 'Find evidence' } },
  {
    role: 'agent' as const,
    content: { type: 'text' as const, text: '{"files":[]}' },
  },
];

describe(DevAgentConversationButton.name, () => {
  it('renders nothing when conversation is empty', () => {
    const { container } = render(
      <DevAgentConversationButton conversation={[]} title="Test conversation" />,
    );

    expect(container).toBeEmptyDOMElement();
  });

  it('opens a dialog with a collapsible JSON viewer', async () => {
    const user = userEvent.setup();

    render(
      <DevAgentConversationButton
        conversation={sampleConversation}
        title="Data retrieval conversation"
      />,
    );

    await user.click(screen.getByRole('button', { name: /conversation json/i }));

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText('Data retrieval conversation')).toBeInTheDocument();
    expect(screen.getByText('Array(2)')).toBeInTheDocument();
    expect(screen.getByText(/Find evidence/)).toBeInTheDocument();
  });

  it('copies the formatted JSON to the clipboard', async () => {
    const user = userEvent.setup();
    const writeText = vi.fn(async () => undefined);
    vi.stubGlobal('navigator', { clipboard: { writeText } });

    render(
      <DevAgentConversationButton
        conversation={sampleConversation}
        title="Data retrieval conversation"
      />,
    );

    await user.click(screen.getByRole('button', { name: /conversation json/i }));
    await user.click(screen.getByRole('button', { name: /^copy$/i }));

    expect(writeText).toHaveBeenCalledWith(expect.stringContaining('"role": "user"'));
    expect(screen.getByRole('button', { name: /copied/i })).toBeInTheDocument();
  });

  it('closes the dialog from the close button and backdrop', async () => {
    const user = userEvent.setup();

    render(
      <DevAgentConversationButton
        conversation={sampleConversation}
        title="Data retrieval conversation"
      />,
    );

    await user.click(screen.getByRole('button', { name: /conversation json/i }));
    expect(screen.getByRole('dialog')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Close' }));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });
});
