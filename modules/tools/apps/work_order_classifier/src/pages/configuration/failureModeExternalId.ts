/** Lowercase, underscore-separated slug suggested for a failure mode external ID. */
export function slugifyExternalId(name: string): string {
	return name
		.toLowerCase()
		.replace(/[^a-z0-9]+/g, "_")
		.replace(/^_+|_+$/g, "");
}

/** Returns an error message when the external ID is empty or contains whitespace. */
export function validateExternalId(externalId: string): string | null {
	const trimmed = externalId.trim();
	if (!trimmed || /\s/.test(trimmed)) {
		return "External ID is required and must not contain spaces.";
	}
	return null;
}
