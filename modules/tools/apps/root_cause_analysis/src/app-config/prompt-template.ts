/**
 * Fill `{{token}}` placeholders in a prompt loaded from the config node.
 * Required tokens are checked when the node is parsed.
 */
export function renderPromptTemplate(
	template: string,
	values: Record<string, string>
): string {
	return template.replace(/\{\{([A-Za-z0-9_]+)\}\}/g, (match, key: string) =>
		Object.hasOwn(values, key) ? values[key] : match
	);
}

/**
 * Render a template line by line and drop the lines that come out empty, so an unused optional
 * token or a blank template line leaves no gap. Newlines inside a token value are kept as they are.
 */
export function renderPromptLines(
	template: string,
	values: Record<string, string>
): string {
	return template
		.split("\n")
		.map((line) => renderPromptTemplate(line, values))
		.filter((line) => line !== "")
		.join("\n");
}
