/**
 * Main Application Component
 * Provides navigation between Work Order Classifier and Configuration.
 */

import { CogniteSdkProvider } from "@cognite/app-sdk/react";
import {
	Alert,
	AlertDescription,
	AlertTitle,
	Button,
	Loader,
} from "@cognite/aura/components";
import {
	Component,
	type ErrorInfo,
	lazy,
	type ReactNode,
	Suspense,
} from "react";
import { AppConfigProvider } from "@/app-config/AppConfigProvider";
import { AgentBootstrap } from "@/components";
import { AppShell, Navigation } from "@/components/layout";
import { AgentBootstrapProvider } from "@/contexts/AgentBootstrapContext";
import { ConfigProvider } from "@/contexts/ConfigContext";
import {
	NavigationProvider,
	useNavigation,
} from "@/contexts/NavigationContext";
import { ServiceProvider } from "@/contexts/ServiceContext";

const ClassifierPage = lazy(() =>
	import("@/pages/ClassifierPage").then((m) => ({
		default: m.ClassifierPage,
	}))
);
const ConfigurationPage = lazy(() =>
	import("@/pages/ConfigurationPage").then((m) => ({
		default: m.ConfigurationPage,
	}))
);

class ErrorBoundary extends Component<
	{ children: ReactNode },
	{ hasError: boolean; message: string }
> {
	constructor(props: { children: ReactNode }) {
		super(props);
		this.state = { hasError: false, message: "" };
	}

	static getDerivedStateFromError(error: Error) {
		return { hasError: true, message: error.message };
	}

	override componentDidCatch(error: Error, info: ErrorInfo) {
		console.error("Unhandled render error:", error, info.componentStack);
	}

	override render() {
		if (this.state.hasError) {
			return (
				<div
					role="alert"
					aria-live="assertive"
					className="flex h-screen items-center justify-center p-8"
				>
					<div className="flex max-w-md flex-col items-center gap-6 text-center">
						<Alert variant="error">
							<AlertTitle>Something went wrong</AlertTitle>
							<AlertDescription>{this.state.message}</AlertDescription>
						</Alert>
						<Button
							variant="secondary"
							onClick={() => window.location.reload()}
						>
							Reload page
						</Button>
					</div>
				</div>
			);
		}
		return this.props.children;
	}
}

function AppContent() {
	const { currentPage } = useNavigation();

	return (
		<div className="flex h-screen flex-col bg-background">
			<AgentBootstrap />
			<Navigation />
			<main className="flex min-h-0 flex-1 flex-col">
				<Suspense
					fallback={
						<output
							className="flex h-full flex-1 items-center justify-center text-muted-foreground"
							aria-live="polite"
							aria-label="Loading page"
						>
							<Loader size={20} />
						</output>
					}
				>
					<AppShell>
						{currentPage === "classifier" && <ClassifierPage />}
						{currentPage === "configuration" && <ConfigurationPage />}
					</AppShell>
				</Suspense>
			</main>
		</div>
	);
}

function App() {
	return (
		<CogniteSdkProvider
			loadingFallback={
				<output
					className="flex h-screen items-center justify-center text-muted-foreground"
					aria-live="polite"
					aria-label="Loading"
				>
					<Loader size={20} />
				</output>
			}
			errorFallback={
				<div
					role="alert"
					className="flex h-screen items-center justify-center p-8 text-center text-sm text-muted-foreground"
				>
					Failed to connect to Fusion
				</div>
			}
		>
			<AppConfigProvider>
				<ErrorBoundary>
					<NavigationProvider>
						<AgentBootstrapProvider>
							<ConfigProvider>
								<ServiceProvider>
									<AppContent />
								</ServiceProvider>
							</ConfigProvider>
						</AgentBootstrapProvider>
					</NavigationProvider>
				</ErrorBoundary>
			</AppConfigProvider>
		</CogniteSdkProvider>
	);
}

export default App;
