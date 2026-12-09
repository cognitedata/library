import type { ReactNode } from "react";

import { useTextFileContent } from "./useFileViewerMedia";

export function TextRenderer({
	url,
	renderLoading,
	renderError,
}: {
	url: string;
	renderLoading: () => ReactNode;
	renderError: (error: Error) => ReactNode;
}) {
	const { content, error } = useTextFileContent(url);

	if (error) return renderError(error);
	if (content === null) return renderLoading();

	return (
		<pre
			style={{
				margin: 0,
				padding: 16,
				overflow: "auto",
				whiteSpace: "pre-wrap",
				wordBreak: "break-word",
				fontSize: 13,
				lineHeight: 1.5,
				fontFamily: "monospace",
			}}
		>
			{content}
		</pre>
	);
}
