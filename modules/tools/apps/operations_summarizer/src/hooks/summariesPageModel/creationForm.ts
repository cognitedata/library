import type { ChangeEvent, Dispatch } from "react";
import { useMemo } from "react";
import { getDisplayName } from "@/config/dataTypes";
import type {
	OperationsAction,
	OperationsState,
} from "@/contexts/operations-summarizer/types";
import type { DataTypeName } from "@/types/operations";
import { toCalendarIsoDate } from "@/utils/dates";
import { generateFilename, stripHtmlTags } from "@/utils/formatting";

export function formatDateForInput(date: Date): string {
	return toCalendarIsoDate(date);
}

export function derivePreservedConfig(
	generationError: unknown,
	state: OperationsState
) {
	if (!generationError) return undefined;

	const selectedTypes = Object.entries(state.summaryContents)
		.filter(([_, selected]) => selected)
		.map(([type, _]) => getDisplayName(type));

	return {
		dateRange: `${formatDateForInput(state.summaryPeriodStart)} to ${formatDateForInput(state.summaryPeriodEnd)}`,
		dataTypes: selectedTypes,
		agent: state.selectedAgent || "No agent selected",
	};
}

const MS_PER_DAY = 1000 * 60 * 60 * 24;

/** Local calendar day index, immune to DST transitions. */
function toLocalDayNumber(date: Date): number {
	return Math.floor(
		Date.UTC(date.getFullYear(), date.getMonth(), date.getDate()) / MS_PER_DAY
	);
}

export function useSummariesCreationComputed(state: OperationsState) {
	const selectedCount = useMemo(
		() => Object.values(state.summaryContents).filter(Boolean).length,
		[state.summaryContents]
	);

	const daysSelected = useMemo(() => {
		const diffDays =
			toLocalDayNumber(state.summaryPeriodEnd) -
			toLocalDayNumber(state.summaryPeriodStart);
		return diffDays < 0 ? 0 : diffDays + 1;
	}, [state.summaryPeriodStart, state.summaryPeriodEnd]);

	return { selectedCount, daysSelected };
}

interface CreationHandlersDeps {
	state: OperationsState;
	dispatch: Dispatch<OperationsAction>;
	generate: () => Promise<{
		markdown: string;
		generatedAt: Date;
		dataTypeTruncation: Partial<
			Record<DataTypeName, { limit: number; hadMoreInCdf: boolean }>
		>;
		cdfResult?: {
			external_id?: string;
			space?: string;
			fusion_url?: string;
			file_name?: string;
		};
	} | null>;
	downloadAsMarkdown: (content: string, filename: string) => void;
	setSavedPdfInfo: (
		info: {
			fileName: string;
			fileId: string | null;
			fusionUrl?: string;
			space?: string;
			externalId?: string;
		} | null
	) => void;
	resolveFusionFileUrl?: (externalId: string) => Promise<string | undefined>;
	setEndDateAdjusted?: (adjusted: boolean) => void;
}

export function createSummariesCreationHandlers(deps: CreationHandlersDeps) {
	const {
		state,
		dispatch,
		generate,
		downloadAsMarkdown,
		setSavedPdfInfo,
		resolveFusionFileUrl,
		setEndDateAdjusted,
	} = deps;

	const handleStartDateChange = (e: ChangeEvent<HTMLInputElement>) => {
		if (!e.target.value) return;
		const date = new Date(`${e.target.value}T00:00:00`);
		if (Number.isNaN(date.getTime())) return;
		dispatch({ type: "SET_SUMMARY_PERIOD_START", payload: date });
		if (toLocalDayNumber(date) > toLocalDayNumber(state.summaryPeriodEnd)) {
			dispatch({ type: "SET_SUMMARY_PERIOD_END", payload: date });
			setEndDateAdjusted?.(true);
		} else {
			setEndDateAdjusted?.(false);
		}
	};

	const handleEndDateChange = (e: ChangeEvent<HTMLInputElement>) => {
		if (!e.target.value) return;
		const date = new Date(`${e.target.value}T00:00:00`);
		if (Number.isNaN(date.getTime())) return;
		if (toLocalDayNumber(date) < toLocalDayNumber(state.summaryPeriodStart))
			return;
		dispatch({ type: "SET_SUMMARY_PERIOD_END", payload: date });
		setEndDateAdjusted?.(false);
	};

	const handleGenerateSummary = async () => {
		if (!state.selectedAgent) return;
		setSavedPdfInfo(null);

		try {
			const result = await generate();
			if (result) {
				dispatch({ type: "SET_SHOW_SUMMARY", payload: true });
				dispatch({
					type: "SET_GENERATED_SUMMARY",
					payload: {
						workOrders: [],
						instances: [],
						fullText: result.markdown,
						generatedAt: result.generatedAt,
						dataTypeTruncation: result.dataTypeTruncation,
					},
				});
				if (result.cdfResult?.external_id) {
					const externalId = result.cdfResult.external_id;
					let fusionUrl: string | undefined;
					if (resolveFusionFileUrl) {
						try {
							fusionUrl = await resolveFusionFileUrl(externalId);
						} catch {
							console.error("Failed to build Fusion file URL");
						}
					}
					setSavedPdfInfo({
						fileName: result.cdfResult.file_name ?? "Operations summary",
						fileId: externalId,
						fusionUrl,
						space: result.cdfResult.space,
						externalId,
					});
				}
			}
		} catch {
			console.error("Error generating summary");
		}
	};

	const handleDownloadMarkdown = () => {
		if (!state.generatedSummary) return;
		const cleanText = stripHtmlTags(state.generatedSummary.fullText);
		const filename = generateFilename(
			"operation_summary",
			state.summaryPeriodStart,
			state.summaryPeriodEnd,
			"md"
		);
		downloadAsMarkdown(cleanText, filename);
	};

	return {
		handleStartDateChange,
		handleEndDateChange,
		handleGenerateSummary,
		handleDownloadMarkdown,
	};
}
