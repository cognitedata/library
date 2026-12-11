import type { ReactNode } from "react";
import { vi } from "vitest";

// Stubs animated streaming text component for deterministic, synchronous test rendering
vi.mock("@/components/ui/StreamingText", () => ({
	StreamingText: ({
		text,
		className,
	}: {
		text: string;
		className?: string;
	}) => <span className={className}>{text}</span>,
	StreamingActionBar: ({
		text,
		children,
		className,
	}: {
		text: string;
		children: ReactNode;
		className?: string;
	}) => (
		<div className={className}>
			<span className="min-w-0 flex-1">{text}</span>
			<div className="ml-auto flex shrink-0 justify-end">{children}</div>
		</div>
	),
	StreamingActionFadeIn: ({
		children,
		className,
	}: {
		visible: boolean;
		children: ReactNode;
		className?: string;
	}) => <div className={className}>{children}</div>,
}));
