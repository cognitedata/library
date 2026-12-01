import { Button } from '@cognite/aura/components/button';
import { IconCode, IconCopy, IconX } from '@tabler/icons-react';
import {
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
  type RefObject,
} from 'react';
import { createPortal } from 'react-dom';

import { CollapsibleJsonViewer } from '@/components/dev/CollapsibleJsonViewer';
import { useEscapeKey } from '@/hooks/useResizablePanel';
import type { AgentConversationMessage } from '@/services/agent/agentChat';
import { copyTextToClipboard } from '@/utils/copyTextToClipboard';
import { isDevMode } from '@/utils/isDevMode';

const VIEWPORT_MARGIN = 16;
const MIN_WIDTH = 480;
const MIN_HEIGHT = 320;
const PREFERRED_WIDTH = 1100;
const PREFERRED_HEIGHT = 640;

interface DialogLayout {
  x: number;
  y: number;
  width: number;
  height: number;
}

interface ViewportBounds {
  width: number;
  height: number;
}

type ResizeMode = 'both' | 'width' | 'height';

function clamp(value: number, min: number, max: number): number {
  return Math.min(Math.max(value, min), max);
}

function getViewportBounds(): ViewportBounds {
  if (typeof document === 'undefined') {
    return { width: PREFERRED_WIDTH, height: PREFERRED_HEIGHT };
  }

  return {
    width: document.documentElement.clientWidth,
    height: document.documentElement.clientHeight,
  };
}

function getViewportLimits(): ViewportBounds {
  const bounds = getViewportBounds();
  return {
    width: Math.max(MIN_WIDTH, bounds.width - VIEWPORT_MARGIN * 2),
    height: Math.max(MIN_HEIGHT, bounds.height - VIEWPORT_MARGIN * 2),
  };
}

function clampLayout(layout: DialogLayout): DialogLayout {
  const { width: maxWidth, height: maxHeight } = getViewportLimits();
  const width = clamp(layout.width, MIN_WIDTH, maxWidth);
  const height = clamp(layout.height, MIN_HEIGHT, maxHeight);
  const bounds = getViewportBounds();
  const x = clamp(layout.x, VIEWPORT_MARGIN, bounds.width - width - VIEWPORT_MARGIN);
  const y = clamp(layout.y, VIEWPORT_MARGIN, bounds.height - height - VIEWPORT_MARGIN);

  return { x, y, width, height };
}

function getDefaultDialogLayout(): DialogLayout {
  const { width: maxWidth, height: maxHeight } = getViewportLimits();
  const width = Math.min(PREFERRED_WIDTH, Math.round(maxWidth * 0.7));
  const height = Math.min(PREFERRED_HEIGHT, Math.round(maxHeight * 0.65));
  const bounds = getViewportBounds();

  return clampLayout({
    x: VIEWPORT_MARGIN + (bounds.width - width) / 2,
    y: VIEWPORT_MARGIN + (bounds.height - height) / 2,
    width,
    height,
  });
}

function useDraggableResizableDialog(
  dialogRef: RefObject<HTMLDivElement | null>,
) {
  const [layout, setLayout] = useState<DialogLayout>(getDefaultDialogLayout);
  const [isResizing, setIsResizing] = useState(false);
  const [isDragging, setIsDragging] = useState(false);
  const [isOpen, setIsOpen] = useState(false);
  const resizeModeRef = useRef<ResizeMode>('both');
  const interactionOriginRef = useRef({
    pointerX: 0,
    pointerY: 0,
    layout: getDefaultDialogLayout(),
    dragOffsetX: 0,
    dragOffsetY: 0,
  });

  const handleSetOpen = useCallback((open: boolean = true) => {
    if (open) {
      setLayout(getDefaultDialogLayout());
    }
    setIsOpen(open);
  }, []);

  const startResize = useCallback(
    (event: ReactMouseEvent, mode: ResizeMode = 'both') => {
      event.preventDefault();
      event.stopPropagation();
      resizeModeRef.current = mode;
      interactionOriginRef.current = {
        pointerX: event.clientX,
        pointerY: event.clientY,
        layout,
        dragOffsetX: 0,
        dragOffsetY: 0,
      };
      setIsResizing(true);
    },
    [layout],
  );

  const startDrag = useCallback(
    (event: ReactMouseEvent) => {
      if ((event.target as HTMLElement).closest('button')) {
        return;
      }

      const rect = dialogRef.current?.getBoundingClientRect();
      if (!rect) {
        return;
      }

      event.preventDefault();
      interactionOriginRef.current = {
        pointerX: event.clientX,
        pointerY: event.clientY,
        layout,
        dragOffsetX: event.clientX - rect.left,
        dragOffsetY: event.clientY - rect.top,
      };
      setIsDragging(true);
    },
    [dialogRef, layout],
  );

  useEffect(() => {
    if (!isResizing && !isDragging) {
      return;
    }

    const handleMouseMove = (event: MouseEvent) => {
      const origin = interactionOriginRef.current;
      const deltaX = event.clientX - origin.pointerX;
      const deltaY = event.clientY - origin.pointerY;

      if (isResizing) {
        const mode = resizeModeRef.current;
        setLayout(
          clampLayout({
            ...origin.layout,
            width:
              mode === 'height'
                ? origin.layout.width
                : origin.layout.width + deltaX,
            height:
              mode === 'width'
                ? origin.layout.height
                : origin.layout.height + deltaY,
          }),
        );
        return;
      }

      setLayout(
        clampLayout({
          ...origin.layout,
          x: event.clientX - origin.dragOffsetX,
          y: event.clientY - origin.dragOffsetY,
        }),
      );
    };

    const handleMouseUp = () => {
      setIsResizing(false);
      setIsDragging(false);
    };

    document.addEventListener('mousemove', handleMouseMove);
    document.addEventListener('mouseup', handleMouseUp);
    document.body.style.userSelect = 'none';
    document.body.style.cursor =
      isResizing && resizeModeRef.current === 'width'
        ? 'ew-resize'
        : isResizing && resizeModeRef.current === 'height'
          ? 'ns-resize'
          : isResizing
            ? 'nwse-resize'
            : 'move';

    return () => {
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
      document.body.style.userSelect = '';
      document.body.style.cursor = '';
    };
  }, [isDragging, isResizing]);

  return { layout, handleSetOpen, isOpen, startResize, startDrag, isResizing, isDragging };
}

export interface DevAgentConversationButtonProps {
  conversation: AgentConversationMessage[] | null | undefined;
  title: string;
}

export function DevAgentConversationButton({
  conversation,
  title,
}: DevAgentConversationButtonProps) {
  const [copyState, setCopyState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const dialogRef = useRef<HTMLDivElement>(null);
  const titleId = useId();
  const { layout, handleSetOpen, isOpen, startResize, startDrag, isResizing, isDragging } =
    useDraggableResizableDialog(dialogRef);

  const formattedJson = useMemo(
    () => (conversation?.length ? JSON.stringify(conversation, null, 2) : ''),
    [conversation],
  );

  const handleCopy = useCallback(async () => {
    const copied = await copyTextToClipboard(formattedJson);
    setCopyState(copied ? 'copied' : 'failed');
    window.setTimeout(() => setCopyState('idle'), 2000);
  }, [formattedJson]);

  useEscapeKey(isOpen, () => handleSetOpen(false));

  if (!isDevMode() || !conversation?.length) {
    return null;
  }

  return (
    <>
      <Button variant="outline" size="sm" onClick={() => handleSetOpen(true)}>
        <IconCode className="mr-2 h-4 w-4" aria-hidden />
        Conversation JSON
      </Button>
      {isOpen &&
        createPortal(
          <>
            <button
              type="button"
              aria-label="Close conversation dialog"
              className="fixed inset-0 z-100 bg-black/50"
              onClick={() => handleSetOpen(false)}
            />
            <div
              ref={dialogRef}
              role="dialog"
              aria-modal="true"
              aria-labelledby={titleId}
              className="fixed z-101 flex flex-col overflow-hidden rounded-lg border border-border bg-background shadow-lg"
              style={{
                top: layout.y,
                left: layout.x,
                width: layout.width,
                minWidth: layout.width,
                maxWidth: layout.width,
                height: layout.height,
                minHeight: layout.height,
                maxHeight: layout.height,
              }}
            >
              <div
                className={`flex shrink-0 cursor-grab items-center justify-between gap-4 border-b border-border px-6 py-4 ${
                  isDragging ? 'cursor-move' : ''
                }`}
                onMouseDown={startDrag}
              >
                <h2 id={titleId} className="min-w-0 text-xl font-semibold select-none">
                  {title}
                </h2>
                <div className="flex items-center gap-2">
                  <Button
                    variant="outline"
                    size="sm"
                    onMouseDown={(event) => event.stopPropagation()}
                    onClick={() => void handleCopy()}
                  >
                    <IconCopy className="mr-2 h-4 w-4" aria-hidden />
                    {copyState === 'copied'
                      ? 'Copied'
                      : copyState === 'failed'
                        ? 'Copy failed'
                        : 'Copy'}
                  </Button>
                  <Button
                    variant="ghost"
                    size="icon-sm"
                    aria-label="Close"
                    onMouseDown={(event) => event.stopPropagation()}
                    onClick={() => handleSetOpen(false)}
                  >
                    <IconX className="h-4 w-4" aria-hidden />
                  </Button>
                </div>
              </div>
              <CollapsibleJsonViewer value={conversation} />
              <div
                role="separator"
                aria-label="Resize dialog width"
                title="Drag to resize width"
                onMouseDown={(event) => startResize(event, 'width')}
                className={`absolute top-0 right-0 z-10 h-full w-2 cursor-ew-resize ${
                  isResizing ? 'bg-primary/10' : 'hover:bg-muted/60'
                }`}
              />
              <div
                role="separator"
                aria-label="Resize dialog height"
                title="Drag to resize height"
                onMouseDown={(event) => startResize(event, 'height')}
                className={`absolute right-2 bottom-0 left-0 z-10 h-2 cursor-ns-resize ${
                  isResizing ? 'bg-primary/10' : 'hover:bg-muted/60'
                }`}
              />
              <div
                role="separator"
                aria-label="Resize dialog"
                title="Drag to resize"
                onMouseDown={(event) => startResize(event, 'both')}
                className={`absolute right-0 bottom-0 z-20 h-5 w-5 cursor-nwse-resize rounded-tl-sm border-t border-l border-border bg-background ${
                  isResizing ? 'bg-primary/10' : 'hover:bg-muted'
                }`}
              />
            </div>
          </>,
          document.body,
        )}
    </>
  );
}
