import { Button } from "@cognite/aura/components/button";
import { IconCode, IconCopy, IconX } from "@tabler/icons-react";
import {
	useCallback,
	useEffect,
	useId,
	useMemo,
	useRef,
	useState,
} from "react";
import { createPortal } from "react-dom";

import { CollapsibleJsonViewer } from "@/components/dev/CollapsibleJsonViewer";
import {
	arrowKeyDelta,
	useDraggableResizableDialog,
} from "@/hooks/useDraggableResizableDialog";
import { useEscapeKey } from "@/hooks/useResizablePanel";
import type { AgentConversationMessage } from "@/services/agent/agentChat";
import { copyTextToClipboard } from "@/utils/copyTextToClipboard";
import { isDevMode } from "@/utils/isDevMode";

export interface DevAgentConversationButtonProps {
	conversation: AgentConversationMessage[] | null | undefined;
	title: string;
}

export function DevAgentConversationButton({
	conversation,
	title,
}: DevAgentConversationButtonProps) {
	const [copyState, setCopyState] = useState<"idle" | "copied" | "failed">(
		"idle"
	);
	const copyResetTimerRef = useRef<number | null>(null);
	const dialogRef = useRef<HTMLDivElement>(null);
	const titleId = useId();
	const {
		layout,
		handleSetOpen,
		isOpen,
		startResize,
		startDrag,
		nudgeLayout,
		isResizing,
		isDragging,
	} = useDraggableResizableDialog(dialogRef);

	const formattedJson = useMemo(
		() => (conversation?.length ? JSON.stringify(conversation, null, 2) : ""),
		[conversation]
	);

	useEffect(() => {
		return () => {
			if (copyResetTimerRef.current !== null) {
				window.clearTimeout(copyResetTimerRef.current);
				copyResetTimerRef.current = null;
			}
		};
	}, []);

	const handleCopy = useCallback(async () => {
		const copied = await copyTextToClipboard(formattedJson);
		setCopyState(copied ? "copied" : "failed");
		if (copyResetTimerRef.current !== null) {
			window.clearTimeout(copyResetTimerRef.current);
		}
		copyResetTimerRef.current = window.setTimeout(() => {
			copyResetTimerRef.current = null;
			setCopyState("idle");
		}, 2000);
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
							<div className="flex shrink-0 items-center justify-between gap-4 border-b border-border px-6 py-4">
								<h2
									id={titleId}
									className="min-w-0 flex-1 text-xl font-semibold"
								>
									<button
										type="button"
										title="Drag or use the arrow keys to move the dialog"
										className={`w-full cursor-grab truncate text-left select-none ${
											isDragging ? "cursor-move" : ""
										}`}
										onMouseDown={startDrag}
										onKeyDown={(event) => {
											const delta = arrowKeyDelta(event);
											if (delta) nudgeLayout({ x: delta.x, y: delta.y });
										}}
									>
										{title}
									</button>
								</h2>
								<div className="flex items-center gap-2">
									<Button
										variant="outline"
										size="sm"
										onClick={() => void handleCopy()}
									>
										<IconCopy className="mr-2 h-4 w-4" aria-hidden />
										{copyState === "copied"
											? "Copied"
											: copyState === "failed"
												? "Copy failed"
												: "Copy"}
									</Button>
									<Button
										variant="ghost"
										size="icon-sm"
										aria-label="Close"
										onClick={() => handleSetOpen(false)}
									>
										<IconX className="h-4 w-4" aria-hidden />
									</Button>
								</div>
							</div>
							<CollapsibleJsonViewer value={conversation} />
							<button
								type="button"
								aria-label="Resize dialog width"
								title="Drag or use the left and right arrow keys to resize the width"
								onMouseDown={(event) => startResize(event, "width")}
								onKeyDown={(event) => {
									const delta = arrowKeyDelta(event);
									if (delta?.x) nudgeLayout({ width: delta.x });
								}}
								className={`absolute top-0 right-0 z-10 h-full w-2 cursor-ew-resize ${
									isResizing ? "bg-primary/10" : "hover:bg-muted/60"
								}`}
							/>
							<button
								type="button"
								aria-label="Resize dialog height"
								title="Drag or use the up and down arrow keys to resize the height"
								onMouseDown={(event) => startResize(event, "height")}
								onKeyDown={(event) => {
									const delta = arrowKeyDelta(event);
									if (delta?.y) nudgeLayout({ height: delta.y });
								}}
								className={`absolute right-2 bottom-0 left-0 z-10 h-2 cursor-ns-resize ${
									isResizing ? "bg-primary/10" : "hover:bg-muted/60"
								}`}
							/>
							<button
								type="button"
								aria-label="Resize dialog"
								title="Drag or use the arrow keys to resize"
								onMouseDown={(event) => startResize(event, "both")}
								onKeyDown={(event) => {
									const delta = arrowKeyDelta(event);
									if (delta) nudgeLayout({ width: delta.x, height: delta.y });
								}}
								className={`absolute right-0 bottom-0 z-20 h-5 w-5 cursor-nwse-resize rounded-tl-sm border-t border-l border-border bg-background ${
									isResizing ? "bg-primary/10" : "hover:bg-muted"
								}`}
							/>
						</div>
					</>,
					document.body
				)}
		</>
	);
}
