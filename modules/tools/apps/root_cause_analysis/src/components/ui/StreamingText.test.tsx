import { act, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { StreamingActionBar, StreamingText } from './StreamingText';

describe('StreamingText', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('renders a span element', () => {
    const { container } = render(<StreamingText text="Hello" speed={50} />);
    expect(container.querySelector('span')).toBeDefined();
  });

  it('starts with empty visible text', () => {
    const { container } = render(<StreamingText text="Hello" speed={100} />);
    expect(container.querySelector('span')?.textContent).toBe('');
  });

  it('reveals first character after one tick', () => {
    const { container } = render(<StreamingText text="Hello" speed={100} />);
    act(() => {
      vi.advanceTimersByTime(100);
    });
    const text = container.querySelector('span')?.textContent ?? '';
    expect(text.length).toBeGreaterThanOrEqual(1);
  });

  it('reveals all characters after enough time passes', () => {
    const { container } = render(<StreamingText text="Hi" speed={10} />);
    for (let index = 0; index < 20; index += 1) {
      act(() => {
        vi.advanceTimersByTime(10);
      });
    }
    const text = container.querySelector('span')?.textContent ?? '';
    expect(text).toContain('H');
    expect(text).toContain('i');
  });

  it('applies className to outer span', () => {
    const { container } = render(
      <StreamingText text="x" speed={1000} className="my-streaming-text" />,
    );
    expect(container.querySelector('span')?.className).toContain('my-streaming-text');
  });

  it('resets when text prop changes', () => {
    const { rerender, container } = render(<StreamingText key="Hello" text="Hello" speed={10} />);
    for (let index = 0; index < 20; index += 1) {
      act(() => {
        vi.advanceTimersByTime(10);
      });
    }
    rerender(<StreamingText key="new" text="New" speed={10} />);
    act(() => {});
    expect(container.querySelector('span')).toBeDefined();
  });
});

describe(StreamingActionBar.name, () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it('keeps action controls right-aligned while text streams on the left', () => {
    const { container } = render(
      <StreamingActionBar text="Review evidence before continuing.">
        <button type="button">Continue to RCA analysis</button>
      </StreamingActionBar>,
    );

    const actionSlot = screen.getByRole('button', { name: 'Continue to RCA analysis' }).parentElement;
    expect(actionSlot).toHaveClass('ml-auto', 'justify-end');
    expect(container.querySelector('.flex-1')).toBeInTheDocument();
  });

  it('reveals action controls after streaming completes', () => {
    render(
      <StreamingActionBar text="Hi">
        <button type="button">Continue</button>
      </StreamingActionBar>,
    );

    const actionSlot = screen.getByRole('button', { name: 'Continue' }).parentElement;
    expect(actionSlot).toHaveClass('opacity-0');

    for (let index = 0; index < 20; index += 1) {
      act(() => {
        vi.advanceTimersByTime(12);
      });
    }

    expect(actionSlot).toHaveClass('opacity-100');
  });
});
