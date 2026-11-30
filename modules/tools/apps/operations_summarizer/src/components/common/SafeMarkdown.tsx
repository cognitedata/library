import { markdownToReact } from "@/utils/markdown-format";

interface SafeMarkdownProps {
	markdown: string;
	className?: string;
}

/**
 * Renders markdown as sanitized React elements (raw HTML is dropped), so no
 * HTML string is ever injected into the DOM.
 */
export function SafeMarkdown({ markdown, className }: SafeMarkdownProps) {
	return <div className={className}>{markdownToReact(markdown)}</div>;
}
