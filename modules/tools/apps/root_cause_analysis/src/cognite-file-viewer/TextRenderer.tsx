import { useTextFileContent } from "./useFileViewerMedia";
import { DefaultError, DefaultLoading } from "./ViewerFallbacks";

export function TextRenderer({ url }: { url: string }) {
	const { content, error } = useTextFileContent(url);

	if (error) return <DefaultError error={error} />;
	if (content === null) return <DefaultLoading />;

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
