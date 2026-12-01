import { type ReactNode, useCallback, useEffect, useRef, useState } from 'react';

import { cn } from '@/lib/utils';

interface StreamingTextProps {
  text: string;
  /** Milliseconds per character. Default 12. */
  speed?: number;
  className?: string;
  /** Called once when the full text has been revealed. */
  onComplete?: () => void;
}

export function StreamingText({
  text,
  speed = 12,
  className,
  onComplete,
}: StreamingTextProps) {

  const completedRef = useRef(false);
  const [count, setCount] = useState(0);

  useEffect(() => {
    if (count >= text.length) {
      if (!completedRef.current) {
        completedRef.current = true;
        onComplete?.();
      }
      return;
    }
    const timer = setTimeout(() => setCount(count => count + 1), speed);
    return () => clearTimeout(timer);
  }, [text, speed, onComplete, count]);

  return (
    <span className={className}>
      {text.slice(0, count)}
      {count < text.length && (
        <span className="ml-0.5 inline-block h-[1em] w-px animate-pulse bg-current/40 align-text-bottom" />
      )}
    </span>
  );
}

export function StreamingActionFadeIn({
  visible,
  children,
  className,
}: {
  visible: boolean;
  children: ReactNode;
  className?: string;
}) {
  return (
    <div
      className={cn(
        'transition-all duration-300',
        visible ? 'translate-x-0 opacity-100' : 'pointer-events-none translate-x-4 opacity-0',
        className,
      )}
    >
      {children}
    </div>
  );
}

/**
 * Streams explanatory text, then fades/slides the action button in once done.
 */
export function StreamingActionBar({
  text,
  children,
  className,
  textClassName = 'text-lg text-secondary-foreground',
}: {
  text: string;
  children: ReactNode;
  className?: string;
  textClassName?: string;
}) {
  const [revealed, setRevealed] = useState(false);
  const [prevText, setPrevText] = useState(text);

  if (prevText !== text) {
    setPrevText(text);
    setRevealed(false);
  }

  const onComplete = useCallback(() => setRevealed(true), []);

  return (
    <div className={cn('flex items-center gap-4', className)}>
      <StreamingText
        key={text}
        text={text}
        className={cn('min-w-0 flex-1', textClassName)}
        onComplete={onComplete}
      />
      <StreamingActionFadeIn
        visible={revealed}
        className="ml-auto flex shrink-0 items-center justify-end gap-2"
      >
        {children}
      </StreamingActionFadeIn>
    </div>
  );
}
