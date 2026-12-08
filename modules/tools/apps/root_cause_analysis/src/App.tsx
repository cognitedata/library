import { CogniteSdkProvider } from "@cognite/app-sdk/react";
import { Loader } from "@cognite/aura/components/loader";
import { lazy, type ReactElement, Suspense } from "react";
import { ErrorBoundary } from "react-error-boundary";

import { AppConfigGate } from "@/app-config/AppConfigGate";
import { AgentWorkflowBar } from "@/components/incident/AgentWorkflowBar";
import { AgentAvailabilityGate } from "@/components/layout/AgentAvailabilityGate";
import { AppErrorFallback } from "@/components/layout/AppErrorFallback";
import { Navigation } from "@/components/layout/Navigation";
import { ColorRampThemeProvider } from "@/contexts/ColorRampThemeProvider";
import { HostAppProvider } from "@/contexts/HostAppProvider";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";

const LandingPage = lazy(() =>
	import("@/pages/LandingPage").then((module) => ({
		default: module.LandingPage,
	}))
);
const IncidentIntake = lazy(() =>
	import("@/pages/IncidentIntake").then((module) => ({
		default: module.IncidentIntake,
	}))
);
const EquipmentOverview = lazy(() =>
	import("@/pages/EquipmentOverview").then((module) => ({
		default: module.EquipmentOverview,
	}))
);
const DataRetrieval = lazy(() =>
	import("@/pages/DataRetrieval").then((module) => ({
		default: module.DataRetrieval,
	}))
);
const RCAAnalysis = lazy(() =>
	import("@/pages/RCAAnalysis").then((module) => ({
		default: module.RCAAnalysis,
	}))
);
const ReportGeneration = lazy(() =>
	import("@/pages/ReportGeneration").then((module) => ({
		default: module.ReportGeneration,
	}))
);

function PageLoadingFallback() {
	return (
		<div
			className="flex flex-1 items-center justify-center"
			role="status"
			aria-live="polite"
		>
			<span className="sr-only">Loading page</span>
			<Loader size={24} aria-hidden />
		</div>
	);
}

function AppContent() {
	const { currentPage } = useNavigation();

	let page: ReactElement;
	switch (currentPage) {
		case "landing":
			page = <LandingPage />;
			break;
		case "incident":
			page = <IncidentIntake />;
			break;
		case "equipment-overview":
			page = <EquipmentOverview />;
			break;
		case "data-retrieval":
			page = <DataRetrieval />;
			break;
		case "analysis-rca":
			page = <RCAAnalysis />;
			break;
		case "report-generation":
			page = <ReportGeneration />;
			break;
		default:
			page = <LandingPage />;
	}

	return <Suspense fallback={<PageLoadingFallback />}>{page}</Suspense>;
}

function App() {
	return (
		<CogniteSdkProvider
			loadingFallback={
				<main
					className="p-8 text-muted-foreground"
					role="status"
					aria-live="polite"
				>
					<h1 className="sr-only">Root Cause Analysis</h1>
					Connecting to CDF…
				</main>
			}
			errorFallback={
				<main className="p-8 text-destructive" role="alert">
					<h1 className="sr-only">Root Cause Analysis</h1>
					Failed to connect to CDF
				</main>
			}
		>
			<AppConfigGate>
				<ErrorBoundary FallbackComponent={AppErrorFallback}>
					<ColorRampThemeProvider>
						<NavigationProvider>
							<HostAppProvider>
								<div className="flex h-screen flex-col overflow-hidden bg-background print:block print:h-auto print:overflow-visible">
									<Navigation />
									<AgentAvailabilityGate>
										<div className="flex min-h-0 flex-1 flex-col overflow-hidden print:block print:h-auto print:min-h-0 print:flex-none print:overflow-visible">
											<AgentWorkflowBar />
											<main className="flex min-h-0 flex-1 flex-col overflow-hidden print:block print:h-auto print:min-h-0 print:flex-none print:overflow-visible">
												<AppContent />
											</main>
										</div>
									</AgentAvailabilityGate>
								</div>
							</HostAppProvider>
						</NavigationProvider>
					</ColorRampThemeProvider>
				</ErrorBoundary>
			</AppConfigGate>
		</CogniteSdkProvider>
	);
}

export default App;
