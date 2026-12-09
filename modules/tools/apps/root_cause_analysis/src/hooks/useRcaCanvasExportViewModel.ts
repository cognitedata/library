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

interface ExportState {
	status: RcaCanvasExportStatus;
	progress: RcaCanvasExportProgress | null;
	conflict: CanvasSummary[] | null;
	defaultCanvasName: string | null;
	suggestedNewName: string | null;
	result: RcaCanvasExportResult | null;
	error: Error | null;
	populateWarnings: string[];
	catalog: RcaDataCatalog | null;
	showOpenPrompt: boolean;
}

const INITIAL: ExportState = {
	status: "idle",
	progress: null,
	conflict: null,
	defaultCanvasName: null,
	suggestedNewName: null,
	result: null,
	error: null,
	populateWarnings: [],
	catalog: null,
	showOpenPrompt: false,
};

export interface RcaCanvasExportParams {
	startingPoint?: StartingPointData | null;
	rcaText: string | null | undefined;
	evidence: ParsedEvidence | null;
}

function buildRcaCanvasName(assetName: string): string {
	return `RCA - ${assetName}`.trim();
}

function openCanvasLink(canvasLink: string): Window | null {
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

	const [state, setState] = useState<ExportState>(INITIAL);

	const assetName = startingPoint?.asset?.name;
	const canExport = Boolean(
		startingPoint?.asset && evidence && rcaText?.trim()
	);

	const patch = useCallback(
		(next: Partial<ExportState>) => setState((prev) => ({ ...prev, ...next })),
		[]
	);

	const fail = useCallback(
		(err: Error, extra?: Partial<ExportState>) =>
			patch({ ...extra, error: err, status: "error", progress: null }),
		[patch]
	);

	const succeed = useCallback(
		(
			result: RcaCanvasExportResult,
			populateWarnings: string[],
			extra?: Partial<ExportState>
		) =>
			patch({
				...extra,
				result,
				populateWarnings,
				showOpenPrompt: true,
				error: null,
				status: "success",
				progress: RCA_CANVAS_EXPORT_STEPS.complete,
			}),
		[patch]
	);

	const reportProgress = useCallback(
		(progress: RcaCanvasExportProgress) => patch({ progress }),
		[patch]
	);

	const run = useCallback(
		(action: () => Promise<void>) => {
			void (async () => {
				try {
					await action();
				} catch (err: unknown) {
					fail(err instanceof Error ? err : new Error(String(err)));
				}
			})();
		},
		[fail]
	);

	const reset = useCallback(() => setState(INITIAL), []);

	const prepareCatalog = useCallback((): RcaDataCatalog | null => {
		if (!sdk || !startingPoint?.asset || !evidence) return null;
		reportProgress(RCA_CANVAS_EXPORT_STEPS.preparingCatalog);
		const built = buildCatalog(startingPoint.asset, evidence);
		patch({ catalog: built });
		return built;
	}, [sdk, startingPoint, evidence, reportProgress, buildCatalog, patch]);

	const finalizeWithPopulation = useCallback(
		async (
			canvasId: string,
			canvasLink: string | undefined,
			activeCatalog: RcaDataCatalog | null
		) => {
			if (!sdk) return;

			patch({ status: "populating" });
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

			if (outcome.populateError) {
				fail(outcome.populateError, {
					result: outcome.result,
					populateWarnings: outcome.warnings,
					conflict: null,
					showOpenPrompt: true,
				});
			} else {
				succeed(outcome.result, outcome.warnings, { conflict: null });
			}
		},
		[
			sdk,
			rcaText,
			reportProgress,
			startingPoint,
			populateFromReport,
			patch,
			fail,
			succeed,
		]
	);

	const runCreateWithName = useCallback(
		async (name: string, activeCatalog: RcaDataCatalog | null) => {
			if (!sdk) {
				throw new Error("CDF SDK not available");
			}
			patch({
				status: "creating",
				progress: RCA_CANVAS_EXPORT_STEPS.creatingCanvas,
			});
			const canvasId = await createCanvas(sdk, resolveCanvasConfig(), name);
			reportProgress(RCA_CANVAS_EXPORT_STEPS.resolvingLink);
			const canvasLink = await resolveFusionLink(sdk, sdk.project, canvasId);
			await finalizeWithPopulation(canvasId, canvasLink, activeCatalog);
		},
		[
			sdk,
			patch,
			finalizeWithPopulation,
			reportProgress,
			createCanvas,
			resolveCanvasConfig,
			resolveFusionLink,
		]
	);

	const startCreate = useCallback(() => {
		if (!assetName?.trim()) {
			fail(new Error("No primary asset selected"));
			return;
		}
		if (!canExport) {
			fail(
				new Error(
					"RCA analysis and evidence are required before exporting a canvas"
				)
			);
			return;
		}
		if (!sdk) {
			fail(new Error("CDF SDK not available"));
			return;
		}

		const canvasName = buildRcaCanvasName(assetName);
		patch({
			error: null,
			result: null,
			populateWarnings: [],
			showOpenPrompt: false,
			defaultCanvasName: canvasName,
			status: "checking",
			progress: RCA_CANVAS_EXPORT_STEPS.checkingName,
		});

		run(async () => {
			const activeCatalog = prepareCatalog();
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
			patch({
				suggestedNewName: nextName,
				conflict: matches,
				status: "idle",
				progress: null,
			});
		});
	}, [
		assetName,
		canExport,
		sdk,
		fail,
		patch,
		prepareCatalog,
		run,
		runCreateWithName,
		reportProgress,
		findByNamePrefix,
		selectUniqueName,
	]);

	const confirmOverwrite = useCallback(() => {
		if (!sdk || !state.defaultCanvasName || state.conflict?.length !== 1) {
			return;
		}

		const existing = state.conflict[0];
		const canvasName = state.defaultCanvasName;
		patch({
			error: null,
			populateWarnings: [],
			conflict: null,
			suggestedNewName: null,
			status: "populating",
			progress: RCA_CANVAS_EXPORT_STEPS.resolvingLink,
		});

		run(async () => {
			const activeCatalog = state.catalog ?? prepareCatalog();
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
				fail(outcome.populateError);
				return;
			}

			reportProgress(RCA_CANVAS_EXPORT_STEPS.resettingCanvas);
			await resetShell(
				sdk,
				resolveCanvasConfig(),
				existing.externalId,
				canvasName
			);

			succeed(outcome.result, outcome.warnings);
		});
	}, [
		sdk,
		state.defaultCanvasName,
		state.conflict,
		state.catalog,
		rcaText,
		startingPoint,
		patch,
		fail,
		succeed,
		prepareCatalog,
		populateFromReport,
		reportProgress,
		resetShell,
		resolveCanvasConfig,
		resolveFusionLink,
		run,
	]);

	const confirmNewName = useCallback(() => {
		if (!sdk || !state.defaultCanvasName) {
			return;
		}

		const resolvedName = state.suggestedNewName;
		const canvasName = state.defaultCanvasName;
		patch({
			error: null,
			populateWarnings: [],
			conflict: null,
			suggestedNewName: null,
			status: "creating",
			progress: RCA_CANVAS_EXPORT_STEPS.creatingCanvas,
		});

		run(async () => {
			const activeCatalog = state.catalog ?? prepareCatalog();
			const name = resolvedName ?? (await resolveUniqueName(sdk, canvasName));
			await runCreateWithName(name, activeCatalog);
		});
	}, [
		sdk,
		state.defaultCanvasName,
		state.suggestedNewName,
		state.catalog,
		patch,
		prepareCatalog,
		run,
		runCreateWithName,
		resolveUniqueName,
	]);

	const cancelConflict = useCallback(() => {
		patch({
			conflict: null,
			suggestedNewName: null,
			status: "idle",
			progress: null,
			showOpenPrompt: false,
		});
	}, [patch]);

	const dismissOpenPrompt = useCallback(() => {
		patch({ showOpenPrompt: false });
	}, [patch]);

	const openResultCanvas = useCallback((): boolean => {
		const canvasLink = state.result?.canvasLink;
		if (!canvasLink) {
			return false;
		}

		patch({ showOpenPrompt: false });
		openCanvasLink(canvasLink);
		return true;
	}, [state.result, patch]);

	const isBusy =
		state.status === "checking" ||
		state.status === "creating" ||
		state.status === "populating";
	const canOverwrite = state.conflict?.length === 1;

	return useMemo(
		() => ({
			status: state.status,
			progress: state.progress,
			conflict: state.conflict,
			defaultCanvasName: state.defaultCanvasName,
			suggestedNewName: state.suggestedNewName,
			result: state.result,
			error: state.error,
			populateWarnings: state.populateWarnings,
			isBusy,
			canOverwrite,
			isConflictDialogOpen: state.conflict !== null,
			showOpenPrompt: state.showOpenPrompt,
			startCreate,
			confirmOverwrite,
			confirmNewName,
			cancelConflict,
			dismissOpenPrompt,
			openResultCanvas,
			reset,
		}),
		[
			state,
			isBusy,
			canOverwrite,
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
