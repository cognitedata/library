import { endOfDay } from "date-fns";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useMemo,
	useState,
} from "react";
import { getEnabledDataTypes, getSummarySpace } from "@/config/dataTypes";
import { useCdfClient } from "@/contexts/CdfClientContext";
import { useNavigation } from "@/contexts/NavigationContext";
import { useOperations } from "@/contexts/OperationsSummarizerContext";
import { useSummariesPageModelDeps } from "@/contexts/summariesPageModelDeps";
import { useEnhancedRefresh } from "@/hooks/useEnhancedRefresh";
import type { SummaryInstance } from "@/types/operations";
import { getRefreshError } from "@/utils/errorHandling";
import { resolveFusionFileUrl } from "@/utils/fusionFileUrl";
import { parseLocalCalendarDate } from "@/utils/summaryPeriod";
import {
	createSummariesCreationHandlers,
	derivePreservedConfig,
	formatDateForInput,
	useSummariesCreationComputed,
} from "./summariesPageModel/creationForm";
import {
	createSummariesErrorRecoveryHandlers,
	createSummariesTableHandlers,
} from "./summariesPageModel/tableActions";

type UseSummariesPageClientDeps = {
	useCdfClient: typeof useCdfClient;
};

const defaultSummariesPageClientDeps: UseSummariesPageClientDeps = {
	useCdfClient,
};

export const UseSummariesPageClientContext =
	createContext<UseSummariesPageClientDeps>(defaultSummariesPageClientDeps);

/**
 * Summaries page ViewModel: list filters, generation, downloads, modals.
 */
export function useSummariesPageModel() {
	const deps = useSummariesPageModelDeps();
	const { downloadOperationSummaryPdfWithSignedUrlFirst } = deps;
	const { useCdfClient: useClient } = useContext(UseSummariesPageClientContext);
	const { sdk } = useClient();
	const { navigate } = useNavigation();
	const { state, dispatch, toggleSummaryContent, retryAgentInit } =
		useOperations();
	const {
		generate,
		cancel: cancelGeneration,
		progress,
		isGenerating,
		elapsedSeconds,
		error: generationError,
		recoverFromError: recoverFromGenerationError,
		retryGeneration,
		canRetry: canRetryGeneration,
		failedTypes: failedGenerationTypes,
		recoveredMarkdown,
	} = deps.useSummaryGeneration();
	const {
		dateFilterEnabled,
		dateRange,
		contentTypeFilterEnabled,
		selectedContentTypes,
		setDateRange,
		toggleContentType,
		setSelectedContentTypes,
		hasActiveFilters,
		toggleDateFilter,
		toggleContentTypeFilter,
		items: summaries,
		scanCapReached,
		isLoading,
		isError: isFetchError,
		refetch,
		pageDisplay,
		hasNextPage: serverHasNext,
		hasPreviousPage: serverHasPrev,
		goToNextPage,
		goToPreviousPage,
		deleteMutation,
		clearFilters,
	} = deps.useSummariesListPipeline();

	const [showCreateForm, setShowCreateForm] = useState(false);
	const [deleteError, setDeleteError] = useState<string | null>(null);
	const [selectedSummary, setSelectedSummary] =
		useState<SummaryInstance | null>(null);
	const [isModalOpen, setIsModalOpen] = useState(false);
	const [savedPdfInfo, setSavedPdfInfo] = useState<{
		fileName: string;
		fileId: string | null;
		fusionUrl?: string;
		space?: string;
		externalId?: string;
	} | null>(null);
	const [startDate, setStartDate] = useState("");
	const [endDate, setEndDate] = useState("");
	const [endDateAdjusted, setEndDateAdjusted] = useState(false);
	const [refreshFailure, setRefreshFailure] = useState<string | null>(null);

	const enabledDataTypes = useMemo(() => getEnabledDataTypes(), []);
	const { selectedCount, daysSelected } = useSummariesCreationComputed(state);

	const {
		refresh: enhancedRefresh,
		isRefreshing: isRefreshingData,
		showSuccess: refreshSuccess,
		showError: refreshError,
		message: refreshMessage,
	} = useEnhancedRefresh({
		onRefresh: async () => {
			try {
				await refetch({ throwOnError: true });
			} catch (err) {
				setRefreshFailure(getRefreshError(err));
				throw err;
			}
		},
		successMessage: "Summaries refreshed",
		errorMessage: "Failed to refresh summaries",
	});

	const dismissRefreshFailure = () => setRefreshFailure(null);
	const retryRefresh = () => {
		setRefreshFailure(null);
		void enhancedRefresh();
	};

	const {
		downloadPdf: robustDownloadPdf,
		downloadMarkdown: robustDownloadMarkdown,
		isDownloading: isDownloadingFile,
		downloadError,
		lastFailedSummary,
		retryLastDownload,
		clearError,
		canRetry,
	} = deps.useSummariesRobustDownload();

	useEffect(() => {
		dispatch({ type: "SET_IS_GENERATING", payload: isGenerating });
	}, [isGenerating, dispatch]);

	const resolveSummaryFusionFileUrl = async (externalId: string) => {
		if (!sdk) return undefined;
		return resolveFusionFileUrl(sdk, {
			space: getSummarySpace(),
			externalId,
			searchQuery: `Summary period: ${formatDateForInput(state.summaryPeriodStart)} to ${formatDateForInput(state.summaryPeriodEnd)}`,
		});
	};

	const creationHandlers = createSummariesCreationHandlers({
		state,
		dispatch,
		generate,
		downloadAsMarkdown: deps.downloadAsMarkdown,
		setSavedPdfInfo,
		resolveFusionFileUrl: resolveSummaryFusionFileUrl,
		setEndDateAdjusted,
	});

	const tableHandlers = createSummariesTableHandlers({
		sdk,
		deleteMutation,
		robustDownloadPdf,
		robustDownloadMarkdown,
		downloadOperationSummaryPdfWithSignedUrlFirst,
		navigate,
		dispatch,
		selectedSummary,
		setDeleteError,
		setSelectedSummary,
		setIsModalOpen,
	});

	const { handleErrorRetry, handleResetToIdle } =
		createSummariesErrorRecoveryHandlers(
			retryGeneration,
			recoverFromGenerationError,
			dispatch,
			{
				setSavedPdfInfo,
				resolveFusionFileUrl: resolveSummaryFusionFileUrl,
			}
		);

	const handleDateFilterApply = useCallback(() => {
		const start = parseLocalCalendarDate(startDate);
		const end = parseLocalCalendarDate(endDate);
		if (!start || !end) return;
		if (!dateFilterEnabled) {
			toggleDateFilter();
		}
		setDateRange({ start, end: endOfDay(end) });
	}, [startDate, endDate, setDateRange, dateFilterEnabled, toggleDateFilter]);

	const preservedConfig = useMemo(
		() => derivePreservedConfig(generationError, state),
		[generationError, state]
	);

	return {
		state,
		dispatch,
		toggleSummaryContent,
		retryAgentInit,
		navigate,
		generate,
		progress,
		isGenerating,
		elapsedSeconds,
		generationError,
		recoverFromGenerationError,
		retryGeneration,
		canRetryGeneration,
		failedGenerationTypes,
		recoveredMarkdown,
		dateFilterEnabled,
		dateRange,
		contentTypeFilterEnabled,
		selectedContentTypes,
		setDateRange,
		toggleContentType,
		setSelectedContentTypes,
		hasActiveFilters,
		toggleDateFilter,
		toggleContentTypeFilter,
		summaries,
		scanCapReached,
		isLoading,
		isFetchError,
		refetch,
		pageDisplay,
		serverHasNext,
		serverHasPrev,
		goToNextPage,
		goToPreviousPage,
		deleteMutation,
		clearFilters,
		showCreateForm,
		setShowCreateForm,
		deleteError,
		selectedSummary,
		setSelectedSummary,
		isModalOpen,
		setIsModalOpen,
		savedPdfInfo,
		startDate,
		setStartDate,
		endDate,
		setEndDate,
		enabledDataTypes,
		enhancedRefresh,
		isRefreshingData,
		refreshSuccess,
		refreshError,
		refreshMessage,
		refreshFailure,
		dismissRefreshFailure,
		retryRefresh,
		endDateAdjusted,
		robustDownloadMarkdown,
		isDownloadingFile,
		downloadError,
		lastFailedSummary,
		retryLastDownload,
		clearError,
		canRetry,
		selectedCount,
		daysSelected,
		...creationHandlers,
		handleCancelGeneration: cancelGeneration,
		handleDateFilterApply,
		...tableHandlers,
		formatDateForInput,
		preservedConfig,
		handleErrorRetry,
		handleResetToIdle,
	};
}

export type SummariesPageViewModel = ReturnType<typeof useSummariesPageModel>;
