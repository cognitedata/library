import type { CogniteClient } from "@cognite/sdk";

export type AuthenticatedRequestOptions = {
	data?: unknown;
	headers?: Record<string, string>;
	params?: Record<string, unknown>;
	responseType?: "json" | "text" | "arraybuffer";
};

export function aiPath(project: string, suffix: string): string {
	return `/api/v1/projects/${project}/ai/${suffix}`;
}

export async function getClientConfig(client: CogniteClient): Promise<{
	baseUrl: string;
	headers: Record<string, string>;
}> {
	await client.authenticate();
	return {
		baseUrl: client.getBaseUrl(),
		headers: client.getDefaultRequestHeaders() as Record<string, string>,
	};
}

/**
 * POST to a CDF API path with OIDC auth applied before the request is sent.
 *
 * Use this instead of `client.post` for direct HTTP calls. The SDK only sets the
 * Authorization header after `authenticate()`; high-level APIs do that internally.
 */
export async function authenticatedPost<T>(
	client: CogniteClient,
	path: string,
	options: AuthenticatedRequestOptions = {}
) {
	await client.authenticate();
	return client.post<T>(path, options);
}
