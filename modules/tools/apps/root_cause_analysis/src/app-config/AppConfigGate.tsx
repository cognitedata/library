import { Button } from "@cognite/aura/components/button";
import { Loader } from "@cognite/aura/components/loader";
import type { ReactNode } from "react";
import type { AppConfigLoadError } from "./AppConfigService";
import { RCA_CONFIG_LOCATION } from "./config-location";
import { AppConfigProvider } from "./context";
import { SUPPORTED_SCHEMA_VERSION } from "./schema";
import { useAppConfigLoaderViewModel } from "./useAppConfigLoaderViewModel";

const MODULE_NAME = "root_cause_analysis";

export function AppConfigGate({ children }: { children: ReactNode }) {
	const { isLoading, config, error, retry } = useAppConfigLoaderViewModel();

	if (isLoading || !config) {
		if (error) return <ConfigSetupScreen error={error} onRetry={retry} />;
		return <ConfigLoadingScreen />;
	}

	return <AppConfigProvider value={config}>{children}</AppConfigProvider>;
}

function ConfigLoadingScreen() {
	return (
		<div
			role="status"
			className="flex h-dvh items-center justify-center"
			aria-live="polite"
			aria-label="Loading configuration"
		>
			<Loader size={20} aria-hidden />
		</div>
	);
}

function ConfigSetupScreen({
	error,
	onRetry,
}: {
	error: AppConfigLoadError;
	onRetry: () => void;
}) {
	const copy = setupCopy(error);
	return (
		<div
			role="alert"
			className="mx-auto flex h-dvh max-w-xl flex-col items-center justify-center gap-4 p-8 text-center"
		>
			<h1 className="text-lg font-medium text-foreground">{copy.title}</h1>
			<p className="text-sm text-muted-foreground">{copy.body}</p>
			{error.issues.length > 0 ? (
				<ul className="w-full list-disc space-y-1 pl-5 text-left text-sm text-muted-foreground">
					{error.issues.map((issue) => (
						<li key={issue}>{issue}</li>
					))}
				</ul>
			) : null}
			<Button type="button" onClick={onRetry}>
				Retry
			</Button>
		</div>
	);
}

function setupCopy(error: AppConfigLoadError): { title: string; body: string } {
	const node = `${RCA_CONFIG_LOCATION.instanceSpace} / ${RCA_CONFIG_LOCATION.nodeExternalId}`;
	switch (error.kind) {
		case "schemaMissing":
			return {
				title: "Root Cause Analysis is not set up",
				body: `Deploy the toolkit module ${MODULE_NAME} so data model ${RCA_CONFIG_LOCATION.dataModelExternalId} and view ${RCA_CONFIG_LOCATION.viewExternalId} exist in space ${RCA_CONFIG_LOCATION.schemaSpace}.`,
			};
		case "notFound":
			return {
				title: "Root Cause Analysis config was not found",
				body: `Deploy the toolkit module ${MODULE_NAME}. The app looks for node ${node}.`,
			};
		case "forbidden":
			return {
				title: "You can't read the Root Cause Analysis config",
				body: `Add dataModels:read for space ${RCA_CONFIG_LOCATION.schemaSpace} and dataModelInstances:read for space ${RCA_CONFIG_LOCATION.instanceSpace} to your access group.`,
			};
		case "unsupportedVersion":
			return {
				title: "This config version is not supported",
				body: `This app reads schema version ${SUPPORTED_SCHEMA_VERSION}. Deploy a matching toolkit module or app.`,
			};
		case "invalid":
			return {
				title: "The Root Cause Analysis config is invalid",
				body: `Fix the issues below on node ${node}, then retry.`,
			};
		case "network":
			return {
				title: "The config could not be loaded",
				body: "Check your connection and try again.",
			};
	}
}
