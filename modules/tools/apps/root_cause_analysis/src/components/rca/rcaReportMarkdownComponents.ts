import { type ComponentProps, createElement } from "react";
import type { Components } from "streamdown";

import { SourceRefLink } from "@/components/rca/SourceRefLink";

function MarkdownImageAsText({ alt, src }: ComponentProps<"img">) {
	const label = alt?.trim();
	const url = src?.trim();
	const text = label && url ? `${label} (${url})` : label || url || "";
	return createElement("span", null, text);
}

/** Streamdown component map — use inside `ValidSourceRefsProvider`. */
export const RCA_REPORT_MARKDOWN_COMPONENTS = {
	a: SourceRefLink,
	img: MarkdownImageAsText,
} as Components;
