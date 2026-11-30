import { markdownToHtml } from "@/utils/formatting";

interface SafeMarkdownProps {
	markdown: string;
	className?: string;
}

/**
 * Renders markdown as HTML. `markdownToHtml` sanitizes its output with rehype-sanitize
 * (raw HTML is dropped), so this is the only place that injects markup into the DOM.
 */
export function SafeMarkdown({ markdown, className }: SafeMarkdownProps) {
	return (
		<div
			className={className}
			// biome-ignore lint/security/noDangerouslySetInnerHtml: markdownToHtml output is sanitized
			dangerouslySetInnerHTML={{ __html: markdownToHtml(markdown) }}
		/>
	);
}
