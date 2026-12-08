/**
 * ViewModel for creating and populating an RCA industrial canvas on Export & Share.
 */

import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import {
	createContext,
	useCallback,
	useContext,
	useMemo,
	useState,
} from "react";
import type { CanvasSummary } from "@/canvas-builder";
import {
	createEmptyCanvas,
	findCanvasesByNamePrefix,
	getCanvasConfig,
	resetCanvasShell,
	resolveCanvasFusionLink,
	selectUniqueCanvasName,
	uniqueCanvasName,
} from "@/canvas-builder";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { populateRcaCanvasFromReport } from "@/services/populateRcaCanvas";
import {
	RCA_CANVAS_EXPORT_STEPS,
	type RcaCanvasExportProgress,
} from "@/services/rcaCanvasExportProgress";
import {
	buildInvestigationRcaCatalog,
	type RcaDataCatalog,
} from "@/services/rcaDataCatalog";
import type { StartingPointData } from "@/types/startingPoint";

const defaultDependencies = {
	useCogniteSdk,
	createEmptyCanvas,
	findCanvasesByNamePrefix,
	getCanvasConfig,
	resetCanvasShell,
	resolveCanvasFusionLink,
	selectUniqueCanvasName,
	uniqueCanvasName,
	populateRcaCanvasFromReport,
	buildInvestigationRcaCatalog,
};

export type RcaCanvasExportViewModelContextType = typeof defaultDependencies;

export const RcaCanvasExportViewModelContext =
	createContext<RcaCanvasExportViewModelContextType>(defaultDependencies);

type RcaCanvasExportStatus =
	| "idle"
	| "checking"
	| "creating"
	| "populating"
	| "success"
	| "error";

interface RcaCanvasExportResult {
	canvasId: string;
	canvasLink?: string;
}

export interface RcaCanvasExportParams {
	startingPoint?: StartingPointData | null;
	rcaText: string | null | undefined;
	evidence: ParsedEvidence | null;
}

export function buildRcaCanvasName(assetName: string): string {
	return `RCA - ${assetName}`.trim();
}

export function openCanvasLink(canvasLink: string): Window | null {
	const popup = window.open(canvasLink, "_blank");
	if (popup) {
		popup.opener = null;
	}
	return popup;
}

export interface RcaCanvasExportViewModel {
	status: RcaCanvasExportStatus;
	progress: RcaCanvasExportProgress | null;
	conflict: CanvasSummary[] | null;
	defaultCanvasName: string | null;
	suggestedNewName: string | null;
	result: RcaCanvasExportResult | null;
	error: Error | null;
	populateWarnings: string[];
	isBusy: boolean;
	canOverwrite: boolean;
	isConflictDialogOpen: boolean;
	showOpenPrompt: boolean;
	startCreate: () => void;
	confirmOverwrite: () => void;
	confirmNewName: () => void;
	cancelConflict: () => void;
	dismissOpenPrompt: () => void;
	openResultCanvas: () => boolean;
	reset: () => void;
}

function buildCatalogForExport(
	startingPoint: StartingPointData,
	evidence: ParsedEvidence,
	buildCatalog: typeof buildInvestigationRcaCatalog
): { catalog: RcaDataCatalog; warnings: string[] } {
	const catalog = buildCatalog(startingPoint.asset, evidence);
	return { catalog, warnings: [] };
}

async function buildCatalogForExportAsync(
	_client: CogniteClient,
	startingPoint: StartingPointData,
	evidence: ParsedEvidence,
	buildCatalog: typeof buildInvestigationRcaCatalog
): Promise<{ catalog: RcaDataCatalog; warnings: string[] }> {
	return buildCatalogForExport(startingPoint, evidence, buildCatalog);
}

async function populateCanvasIfPossible(
	client: CogniteClient,
	canvasId: string,
	canvasLink: string | undefined,
	rcaText: string | undefined,
	catalog: RcaDataCatalog | null,
	startingPoint: StartingPointData | null | undefined,
	populateFromReport: typeof populateRcaCanvasFromReport,
	onProgress?: (progress: RcaCanvasExportProgress) => void
): Promise<{
	result: RcaCanvasExportResult;
	warnings: string[];
	populateError: Error | null;
}> {
	const result: RcaCanvasExportResult = { canvasId, canvasLink };

	if (!rcaText?.trim() || !catalog) {
		return { result, warnings: [], populateError: null };
	}

	try {
		const { warnings } = await populateFromReport(
			client,
			client.project,
			canvasId,
			{
				rcaText,
				catalog,
				...(startingPoint ? { startingPoint } : {}),
				onProgress,
			}
		);
		return { result, warnings, populateError: null };
	} catch (err: unknown) {
		const message = err instanceof Error ? err.message : String(err);
		return {
			result,
			warnings: [],
			populateError: new Error(
				`Canvas created but population failed: ${message}`
			),
		};
	}
}

export function useRcaCanvasExportViewModel({
	startingPoint,
	rcaText,
	evidence,
}: RcaCanvasExportParams): RcaCanvasExportViewModel {
	const {
		useCogniteSdk: useSdk,
		createEmptyCanvas: createCanvas,
		findCanvasesByNamePrefix: findByNamePrefix,
		getCanvasConfig: resolveCanvasConfig,
		resetCanvasShell: resetShell,
		resolveCanvasFusionLink: resolveFusionLink,
		selectUniqueCanvasName: selectUniqueName,
		uniqueCanvasName: resolveUniqueName,
		populateRcaCanvasFromReport: populateFromReport,
		buildInvestigationRcaCatalog: buildCatalog,
	} = useContext(RcaCanvasExportViewModelContext);
	const sdk = useSdk();

	const [status, setStatus] = useState<RcaCanvasExportStatus>("idle");
	const [progress, setProgress] = useState<RcaCanvasExportProgress | null>(
		null
	);
	const [conflict, setConflict] = useState<CanvasSummary[] | null>(null);
	const [defaultCanvasName, setDefaultCanvasName] = useState<string | null>(
		null
	);
	const [suggestedNewName, setSuggestedNewName] = useState<string | null>(null);
	const [result, setResult] = useState<RcaCanvasExportResult | null>(null);
	const [error, setError] = useState<Error | null>(null);
	const [populateWarnings, setPopulateWarnings] = useState<string[]>([]);
	const [catalog, setCatalog] = useState<RcaDataCatalog | null>(null);
	const [catalogWarnings, setCatalogWarnings] = useState<string[]>([]);
	const [showOpenPrompt, setShowOpenPrompt] = useState(false);

	const assetName = startingPoint?.asset?.name;
	const canExport = Boolean(
		startingPoint?.asset && evidence && rcaText?.trim()
	);

	const reportProgress = useCallback((next: RcaCanvasExportProgress) => {
		setProgress(next);
	}, []);

	const reset = useCallback(() => {
		setStatus("idle");
		setProgress(null);
		setConflict(null);
		setDefaultCanvasName(null);
		setSuggestedNewName(null);
		setResult(null);
		setError(null);
		setPopulateWarnings([]);
		setCatalog(null);
		setCatalogWarnings([]);
		setShowOpenPrompt(false);
	}, []);

	const prepareCatalog =
		useCallback(async (): Promise<RcaDataCatalog | null> => {
			if (!sdk || !startingPoint?.asset || !evidence) return null;
			reportProgress(RCA_CANVAS_EXPORT_STEPS.preparingCatalog);
			const { catalog: built, warnings } = await buildCatalogForExportAsync(
				sdk,
				startingPoint,
				evidence,
				buildCatalog
			);
			setCatalog(built);
			setCatalogWarnings(warnings);
			return built;
		}, [sdk, startingPoint, evidence, reportProgress, buildCatalog]);

	const finalizeWithPopulation = useCallback(
		async (
			canvasId: string,
			canvasLink: string | undefined,
			activeCatalog: RcaDataCatalog | null
		) => {
			if (!sdk) return;

			setStatus("populating");
			const outcome = await populateCanvasIfPossible(
				sdk,
				canvasId,
				canvasLink,
				rcaText ?? undefined,
				activeCatalog,
				startingPoint,
				populateFromReport,
				reportProgress
			);

			setResult(outcome.result);
			setPopulateWarnings([...catalogWarnings, ...outcome.warnings]);
			setConflict(null);
			setShowOpenPrompt(true);

			if (outcome.populateError) {
				setError(outcome.populateError);
				setStatus("error");
				setProgress(null);
			} else {
				setError(null);
				setStatus("success");
				setProgress(RCA_CANVAS_EXPORT_STEPS.complete);
			}
		},
		[
			sdk,
			rcaText,
			catalogWarnings,
			reportProgress,
			startingPoint,
			populateFromReport,
		]
	);

	const runCreateWithName = useCallback(
		async (name: string, activeCatalog: RcaDataCatalog | null) => {
			if (!sdk) {
				throw new Error("CDF SDK not available");
			}
			setStatus("creating");
			reportProgress(RCA_CANVAS_EXPORT_STEPS.creatingCanvas);
			const canvasId = await createCanvas(sdk, resolveCanvasConfig(), name);
			reportProgress(RCA_CANVAS_EXPORT_STEPS.resolvingLink);
			const canvasLink = await resolveFusionLink(sdk, sdk.project, canvasId);
			await finalizeWithPopulation(canvasId, canvasLink, activeCatalog);
		},
		[
			sdk,
			finalizeWithPopulation,
			reportProgress,
			createCanvas,
			resolveCanvasConfig,
			resolveFusionLink,
		]
	);

	const startCreate = useCallback(() => {
		if (!assetName?.trim()) {
			setError(new Error("No primary asset selected"));
			setStatus("error");
			return;
		}
		if (!canExport) {
			setError(
				new Error(
					"RCA analysis and evidence are required before exporting a canvas"
				)
			);
			setStatus("error");
			return;
		}
		if (!sdk) {
			setError(new Error("CDF SDK not available"));
			setStatus("error");
			return;
		}

		const canvasName = buildRcaCanvasName(assetName);
		setError(null);
		setResult(null);
		setPopulateWarnings([]);
		setShowOpenPrompt(false);
		setDefaultCanvasName(canvasName);
		setStatus("checking");
		reportProgress(RCA_CANVAS_EXPORT_STEPS.checkingName);

		void (async () => {
			try {
				const activeCatalog = await prepareCatalog();
				reportProgress(RCA_CANVAS_EXPORT_STEPS.checkingName);
				// Single prefix fetch serves both conflict detection and suggestion.
				const candidates = await findByNamePrefix(sdk, canvasName);
				const trimmed = canvasName.trim();
				const matches = candidates.filter(
					(candidate) => candidate.name.trim() === trimmed
				);

				if (matches.length === 0) {
					await runCreateWithName(canvasName, activeCatalog);
					return;
				}

				const nextName = selectUniqueName(
					candidates.map((candidate) => candidate.name),
					canvasName
				);
				setSuggestedNewName(nextName);
				setConflict(matches);
				setStatus("idle");
				setProgress(null);
			} catch (err: unknown) {
				setError(err instanceof Error ? err : new Error(String(err)));
				setStatus("error");
				setProgress(null);
			}
		})();
	}, [
		assetName,
		canExport,
		sdk,
		prepareCatalog,
		runCreateWithName,
		reportProgress,
		findByNamePrefix,
		selectUniqueName,
	]);

	const confirmOverwrite = useCallback(() => {
		if (!sdk || !defaultCanvasName || conflict?.length !== 1) {
			return;
		}

		const existing = conflict[0];
		setError(null);
		setPopulateWarnings([]);
		setConflict(null);
		setSuggestedNewName(null);
		setStatus("populating");
		reportProgress(RCA_CANVAS_EXPORT_STEPS.resolvingLink);

		void (async () => {
			try {
				const activeCatalog = catalog ?? (await prepareCatalog());
				const canvasLink = await resolveFusionLink(
					sdk,
					sdk.project,
					existing.externalId
				);
				const outcome = await populateCanvasIfPossible(
					sdk,
					existing.externalId,
					canvasLink,
					rcaText ?? undefined,
					activeCatalog,
					startingPoint,
					populateFromReport,
					reportProgress
				);

				if (outcome.populateError) {
					setError(outcome.populateError);
					setStatus("error");
					setProgress(null);
					return;
				}

				reportProgress(RCA_CANVAS_EXPORT_STEPS.resettingCanvas);
				await resetShell(
					sdk,
					resolveCanvasConfig(),
					existing.externalId,
					defaultCanvasName
				);

				setResult(outcome.result);
				setPopulateWarnings([...catalogWarnings, ...outcome.warnings]);
				setShowOpenPrompt(true);
				setError(null);
				setStatus("success");
				setProgress(RCA_CANVAS_EXPORT_STEPS.complete);
			} catch (err: unknown) {
				setError(err instanceof Error ? err : new Error(String(err)));
				setStatus("error");
				setProgress(null);
			}
		})();
	}, [
		sdk,
		defaultCanvasName,
		conflict,
		catalog,
		catalogWarnings,
		rcaText,
		startingPoint,
		prepareCatalog,
		populateFromReport,
		reportProgress,
		resetShell,
		resolveCanvasConfig,
		resolveFusionLink,
	]);

	const confirmNewName = useCallback(() => {
		if (!sdk || !defaultCanvasName) {
			return;
		}

		const resolvedName = suggestedNewName;
		setError(null);
		setPopulateWarnings([]);
		setConflict(null);
		setSuggestedNewName(null);
		setStatus("creating");
		reportProgress(RCA_CANVAS_EXPORT_STEPS.creatingCanvas);

		void (async () => {
			try {
				const activeCatalog = catalog ?? (await prepareCatalog());
				const name =
					resolvedName ?? (await resolveUniqueName(sdk, defaultCanvasName));
				await runCreateWithName(name, activeCatalog);
			} catch (err: unknown) {
				setError(err instanceof Error ? err : new Error(String(err)));
				setStatus("error");
				setProgress(null);
			}
		})();
	}, [
		sdk,
		defaultCanvasName,
		suggestedNewName,
		catalog,
		prepareCatalog,
		runCreateWithName,
		reportProgress,
		resolveUniqueName,
	]);

	const cancelConflict = useCallback(() => {
		setConflict(null);
		setSuggestedNewName(null);
		setStatus("idle");
		setProgress(null);
		setShowOpenPrompt(false);
	}, []);

	const dismissOpenPrompt = useCallback(() => {
		setShowOpenPrompt(false);
	}, []);

	const openResultCanvas = useCallback((): boolean => {
		const canvasLink = result?.canvasLink;
		if (!canvasLink) {
			return false;
		}

		setShowOpenPrompt(false);
		openCanvasLink(canvasLink);
		return true;
	}, [result]);

	const isBusy =
		status === "checking" || status === "creating" || status === "populating";
	const canOverwrite = conflict?.length === 1;

	const allPopulateWarnings = useMemo(
		() => [...catalogWarnings, ...populateWarnings],
		[catalogWarnings, populateWarnings]
	);

	return useMemo(
		() => ({
			status,
			progress,
			conflict,
			defaultCanvasName,
			suggestedNewName,
			result,
			error,
			populateWarnings: allPopulateWarnings,
			isBusy,
			canOverwrite,
			isConflictDialogOpen: conflict !== null,
			showOpenPrompt,
			startCreate,
			confirmOverwrite,
			confirmNewName,
			cancelConflict,
			dismissOpenPrompt,
			openResultCanvas,
			reset,
		}),
		[
			status,
			progress,
			conflict,
			defaultCanvasName,
			suggestedNewName,
			result,
			error,
			allPopulateWarnings,
			isBusy,
			canOverwrite,
			showOpenPrompt,
			startCreate,
			confirmOverwrite,
			confirmNewName,
			cancelConflict,
			dismissOpenPrompt,
			openResultCanvas,
			reset,
		]
	);
}
