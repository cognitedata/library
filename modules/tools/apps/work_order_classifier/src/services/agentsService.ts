/**
 * Agents CDF service – list, create, update, chat, get agent details, default agent ID.
 * Uses `cdfFetch` (REST via fetch with CDF auth headers), not the SDK, because the Agents API is not in `@cognite/sdk`.
 */

import type { CogniteClient } from "@cognite/sdk";
import { getAppConfig } from "@/app-config/runtime";
import {
	buildAgentChatUrl,
	buildAgentsListUrl,
	createCDFHeaders,
	getCdfApiVersion,
	getClientConfigOrNull,
} from "@/utils/api";
import { cdfFetch } from "@/utils/cdf-request";

// ============================================================================
// Types
// ============================================================================

export interface AgentSummary {
	externalId: string;
	name: string;
	description?: string;
	model?: string;
	runtimeVersion?: string;
	instructions?: string;
}

export interface AgentUpdateParams {
	name?: string;
	description?: string;
	instructions?: string;
	model?: string;
	runtimeVersion?: string;
	tools?: unknown[];
}

/** A single runtime version entry from the availability API. */
export interface AgentRuntimeInfo {
	version: string;
	releaseStage: "stable" | "preview";
	visibility: "public" | "hidden";
}

/**
 * Raw agent item as returned by the CDF Agents API
 * (GET /ai/agents and POST /ai/agents/byids).
 * Based on https://api-docs.cognite.com/20230101-alpha/tag/Agents
 */
interface CdfAgentItem {
	externalId: string;
	name: string;
	model: string;
	runtimeVersion: string;
	description?: string;
	instructions?: string;
	ownerId?: string;
	tools?: unknown[];
	createdTime?: number;
	lastUpdatedTime?: number;
}

/** Envelope returned by list and byids endpoints. */
interface CdfAgentListResponse {
	items: CdfAgentItem[];
}

/**
 * Request body item for POST /ai/agents (upsert).
 * Based on https://api-docs.cognite.com/20230101-alpha/tag/Agents/operation/main_ai_agents_post
 */
export interface CdfAgentUpsertItem {
	externalId: string;
	name: string;
	model: string;
	description?: string;
	instructions?: string;
	runtimeVersion?: string;
	tools?: unknown[];
}

// ============================================================================
// Default agent config
// ============================================================================

export function getDefaultAgentExternalId(
	client: CogniteClient | null
): string {
	const cfg = getClientConfigOrNull(client);
	const project = cfg?.project ?? "default";
	const suffix =
		getAppConfig().agent.externalIdSuffix ??
		"work_order_classifier_helper_agent";
	return `${project}_${suffix}`;
}

export function getDefaultAgentInstructions(): string {
	return getAppConfig().agent.instructions;
}

// ============================================================================
// Agent CRUD
// ============================================================================

export async function listAgents(
	client: CogniteClient | null
): Promise<AgentSummary[]> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return [];
	const url = buildAgentsListUrl(cfg.project, cfg.baseUrl);
	const response = await cdfFetch(url, {
		headers: { ...cfg.headers, "cdf-version": getCdfApiVersion() },
	});
	if (!response.ok) {
		const err = await response.text();
		throw new Error(`Failed to list agents: ${response.status}: ${err}`);
	}
	const data = (await response.json()) as CdfAgentListResponse;
	return data.items.map((a) => ({
		externalId: a.externalId,
		name: a.name,
		description: a.description,
		model: a.model,
		runtimeVersion: a.runtimeVersion,
		instructions: a.instructions,
	}));
}

export async function getSupportedModelNames(
	client: CogniteClient | null
): Promise<string[]> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return [];
	const url = `${cfg.baseUrl}/api/v1/projects/${cfg.project}/ai/services/availability`;
	const response = await cdfFetch(url, {
		headers: { ...cfg.headers, "cdf-version": getCdfApiVersion() },
	});
	if (!response.ok) {
		const err = await response.text();
		throw new Error(`Failed to load models: ${response.status}: ${err}`);
	}
	const data = await response.json();
	const models: unknown[] = data?.languageModels ?? [];
	return models
		.map((lm) => String((lm as Record<string, unknown>).name ?? ""))
		.sort();
}

/**
 * Returns the list of agent runtime versions from the availability API.
 * Falls back to the known stable/preview versions when the API omits them or the
 * request fails. The failure stays silent because this module has no logger and
 * the configuration UI still needs a version list. Model lookups throw instead.
 */
export async function getSupportedRuntimeVersions(
	client: CogniteClient | null
): Promise<AgentRuntimeInfo[]> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return getAppConfig().agent.fallbackRuntimeVersions;
	const url = `${cfg.baseUrl}/api/v1/projects/${cfg.project}/ai/services/availability`;
	try {
		const response = await cdfFetch(url, {
			headers: { ...cfg.headers, "cdf-version": getCdfApiVersion() },
		});
		// Keep the known versions when availability fails. See the function comment.
		if (!response.ok) return getAppConfig().agent.fallbackRuntimeVersions;
		const data = await response.json();
		// The /ai/agents item carries agentRuntimeVersions and defaultRuntimeVersion
		const items: unknown[] = data?.items ?? [];
		const agentItem = items.find(
			(it) => (it as Record<string, unknown>).path === "/ai/agents"
		) as Record<string, unknown> | undefined;

		const runtimes: unknown[] =
			(agentItem?.agentRuntimeVersions as unknown[]) ?? [];
		if (runtimes.length === 0)
			return getAppConfig().agent.fallbackRuntimeVersions;

		return runtimes.map((r) => {
			const rv = r as Record<string, unknown>;
			return {
				version: String(rv.version ?? ""),
				releaseStage: (rv.releaseStage === "preview" ? "preview" : "stable") as
					| "stable"
					| "preview",
				visibility: (rv.visibility === "hidden" ? "hidden" : "public") as
					| "public"
					| "hidden",
			};
		});
	} catch {
		return getAppConfig().agent.fallbackRuntimeVersions;
	}
}

/**
 * Upserts (creates or updates) an agent. Returns the externalId on success.
 * Throws on network or API errors.
 */
export async function upsertAgent(
	client: CogniteClient | null,
	params: CdfAgentUpsertItem
): Promise<string> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) throw new Error("Client not available");
	const url = buildAgentsListUrl(cfg.project, cfg.baseUrl);
	const item: CdfAgentUpsertItem = {
		externalId: params.externalId,
		name: params.name,
		model: params.model,
		description: params.description ?? "",
		instructions: params.instructions ?? "",
		tools: params.tools ?? [],
		...(params.runtimeVersion ? { runtimeVersion: params.runtimeVersion } : {}),
	};
	const body = JSON.stringify({ items: [item] });
	const response = await cdfFetch(url, {
		method: "POST",
		headers: createCDFHeaders(cfg.headers),
		body,
	});
	if (!response.ok) {
		const err = await response.text();
		throw new Error(`Failed to upsert agent: ${response.status}: ${err}`);
	}
	return params.externalId;
}

/**
 * Looks up the toolkit-deployed helper agent.
 * Throws when it is missing. The app does not create it.
 */
export async function ensureDefaultAgent(
	client: CogniteClient | null
): Promise<{ externalId: string }> {
	const externalId = getDefaultAgentExternalId(client);
	const existing = await getAgentDetails(client, externalId);
	if (!existing) {
		throw new Error(
			`Agent ${externalId} was not found. Deploy the work_order_classifier Toolkit module before opening the app.`
		);
	}
	return { externalId };
}

/**
 * Updates an existing agent by merging the given fields over its current state.
 * Returns true on success, false if the agent is not found.
 * Throws on network/API errors.
 */
export async function updateAgent(
	client: CogniteClient | null,
	externalId: string,
	params: AgentUpdateParams
): Promise<boolean> {
	const existing = await getAgentDetails(client, externalId);
	if (!existing) return false;

	await upsertAgent(client, {
		externalId,
		name: params.name ?? existing.name,
		description: params.description ?? existing.description,
		instructions: params.instructions ?? existing.instructions,
		model: params.model ?? existing.model ?? getAppConfig().agent.fallbackModel,
		runtimeVersion: params.runtimeVersion ?? existing.runtimeVersion,
		tools: params.tools ?? existing.tools ?? [],
	});
	return true;
}

// ============================================================================
// Agent details + chat
// ============================================================================

/**
 * Fetches a single agent by externalId using POST /agents/byids.
 * Returns null only when the API succeeds with no item. Throws on HTTP or network errors.
 */
export async function getAgentDetails(
	client: CogniteClient | null,
	externalId: string
): Promise<{
	external_id: string;
	name: string;
	description?: string;
	model?: string;
	runtimeVersion?: string;
	instructions?: string;
	tools?: unknown[];
} | null> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return null;
	const url = `${buildAgentsListUrl(cfg.project, cfg.baseUrl)}/byids`;
	const response = await cdfFetch(url, {
		method: "POST",
		headers: createCDFHeaders(cfg.headers),
		body: JSON.stringify({ items: [{ externalId }], ignoreUnknownIds: true }),
	});
	if (!response.ok) {
		const err = await response.text();
		throw new Error(`Failed to get agent details: ${response.status}: ${err}`);
	}
	const data = (await response.json()) as CdfAgentListResponse;
	const agent = data.items[0];
	if (!agent) return null;
	return {
		external_id: agent.externalId,
		name: agent.name,
		description: agent.description,
		model: agent.model,
		runtimeVersion: agent.runtimeVersion,
		instructions: agent.instructions,
		tools: agent.tools,
	};
}

/** Agent chat – single request/response (no streaming). */
export async function agentChat(
	client: CogniteClient | null,
	agentId: string,
	userMessage: string
): Promise<{ text: string } | { error: string }> {
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return { error: "Client not available" };
	const url = buildAgentChatUrl(cfg.project, cfg.baseUrl);
	const body = JSON.stringify({
		agentId,
		messages: [{ role: "user", content: { type: "text", text: userMessage } }],
		stream: false,
	});

	try {
		const response = await cdfFetch(url, {
			method: "POST",
			headers: createCDFHeaders(cfg.headers),
			body,
		});

		if (!response.ok) {
			const err = await response.text();
			return { error: `${response.status}: ${err}` };
		}

		const data = await response.json();
		const messages = data?.response?.messages ?? data?.messages ?? [];
		const last = messages[messages.length - 1];
		const text = last?.content?.text ?? last?.text ?? data?.text ?? "";
		return { text: String(text) };
	} catch (err) {
		const message = err instanceof Error ? err.message : "Network error";
		return { error: `Network error: ${message}` };
	}
}
