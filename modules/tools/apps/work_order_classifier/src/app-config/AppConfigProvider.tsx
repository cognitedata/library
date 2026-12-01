import { useCogniteSdk } from "@cognite/app-sdk/react";
import {
	Alert,
	AlertDescription,
	AlertTitle,
	Button,
	Loader,
} from "@cognite/aura/components";
import {
	type ReactNode,
	useCallback,
	useEffect,
	useRef,
	useState,
} from "react";
import { AppConfigLoadError, loadAppConfig } from "./loadAppConfig";
import { clearAppConfig, setAppConfig } from "./runtime";

type LoadState =
	| { status: "loading" }
	| { status: "ready" }
	| { status: "error"; message: string; reason: string };

const REASON_TITLE: Record<string, string> = {
	not_found: "Config node was not found",
	no_access: "No access to the config node",
	bad_schema: "Config schema is not supported",
	bad_section: "Config node is incomplete",
};

/**
 * Loads the toolkit config node and blocks the app until it is valid.
 */
export function AppConfigProvider({ children }: { children: ReactNode }) {
	const sdk = useCogniteSdk();
	const sdkRef = useRef(sdk);
	sdkRef.current = sdk;
	const [state, setState] = useState<LoadState>({ status: "loading" });
	const [attempt, setAttempt] = useState(0);

	const retry = useCallback(() => {
		clearAppConfig();
		setState({ status: "loading" });
		setAttempt((value) => value + 1);
	}, []);

	// sdk.project and attempt retrigger load; the body reads the latest sdk from a ref.
	// biome-ignore lint/correctness/useExhaustiveDependencies: project and attempt retrigger load without being read in the body
	useEffect(() => {
		const currentSdk = sdkRef.current;
		if (!currentSdk) return;
		let cancelled = false;
		setState({ status: "loading" });
		loadAppConfig(currentSdk)
			.then((config) => {
				if (cancelled) return;
				setAppConfig(config);
				setState({ status: "ready" });
			})
			.catch((error: unknown) => {
				if (cancelled) return;
				clearAppConfig();
				if (error instanceof AppConfigLoadError) {
					setState({
						status: "error",
						message: error.message,
						reason: error.reason,
					});
					return;
				}
				const message =
					error instanceof Error ? error.message : "Could not load app config.";
				setState({ status: "error", message, reason: "not_found" });
			});
		return () => {
			cancelled = true;
		};
	}, [sdk?.project, attempt]);

	if (!sdk || state.status === "loading") {
		return (
			<output
				className="flex h-screen items-center justify-center text-muted-foreground"
				aria-live="polite"
				aria-label="Loading configuration"
			>
				<Loader size={20} />
			</output>
		);
	}

	if (state.status === "error") {
		return (
			<div
				role="alert"
				className="flex h-screen items-center justify-center p-8"
			>
				<div className="flex max-w-lg flex-col items-center gap-6 text-center">
					<Alert variant="error">
						<AlertTitle>
							{REASON_TITLE[state.reason] ?? "Configuration is unavailable"}
						</AlertTitle>
						<AlertDescription>
							{state.message} Deploy the work_order_classifier Toolkit module,
							then retry.
						</AlertDescription>
					</Alert>
					<Button variant="secondary" onClick={retry}>
						Retry
					</Button>
				</div>
			</div>
		);
	}

	return children;
}
