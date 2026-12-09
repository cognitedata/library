export function DefaultLoading({
	label = "Loading file...",
}: {
	label?: string;
}) {
	return <div style={{ padding: 16, color: "#666" }}>{label}</div>;
}

export function DefaultError({
	error,
	label = "Failed to load file",
}: {
	error: Error;
	label?: string;
}) {
	return (
		<div style={{ padding: 16, color: "#c00" }}>
			{label}: {error.message}
		</div>
	);
}

export function DefaultUnsupported({
	mimeType,
}: {
	mimeType: string | undefined;
}) {
	return (
		<div style={{ padding: 16, color: "#666" }}>
			Unsupported file type{mimeType ? `: ${mimeType}` : ""}
		</div>
	);
}
