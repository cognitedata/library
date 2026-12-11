import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import { useQuery } from "@tanstack/react-query";
import {
	createContext,
	useCallback,
	useContext,
	useEffect,
	useRef,
	useState,
} from "react";
import { resolveAppConfig } from "@/app-config/load";

import {
	searchAssetsWithAnd,
	searchAssetsWithOr,
} from "@/services/assetSearch";
import { searchNotificationsByPrefix } from "@/services/notificationSearch";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";

export type IntakeEntrySearchResult =
	| { kind: "asset"; asset: AssetSummary }
	| { kind: "notification"; notification: StartingPointNotification };

type IntakeEntrySearchPartialFailure = "assets" | "notifications";

export type IntakeEntrySearchData = {
	results: IntakeEntrySearchResult[];
	partialFailure?: IntakeEntrySearchPartialFailure;
};

type ExecuteIntakeEntrySearchDeps = {
	searchAssetsWithAnd: typeof searchAssetsWithAnd;
	searchAssetsWithOr: typeof searchAssetsWithOr;
	searchNotificationsByPrefix: typeof searchNotificationsByPrefix;
};

const defaultExecuteDeps: ExecuteIntakeEntrySearchDeps = {
	searchAssetsWithAnd,
	searchAssetsWithOr,
	searchNotificationsByPrefix,
};

function getIntakeEntryPartialFailureMessage(
	failure: IntakeEntrySearchPartialFailure
): string {
	if (failure === "assets") {
		return "Unable to check assets. Other results are shown below.";
	}
	return "Unable to check notifications. Other results are shown below.";
}

function mergeSearchErrors(reasons: unknown[]): Error {
	const labels = ["Assets", "Notifications"] as const;
	const parts = reasons
		.map((reason, index) => {
			if (reason instanceof Error && reason.message) {
				return `${labels[index]}: ${reason.message}`;
			}
			return null;
		})
		.filter((part): part is string => part !== null);

	const detail = parts.length > 0 ? ` ${parts.join(" ")}` : "";
	return new Error(`Unable to check assets and notifications.${detail}`.trim());
}

function buildResults(
	assets: AssetSummary[],
	notifications: StartingPointNotification[]
): IntakeEntrySearchResult[] {
	const notificationResults: IntakeEntrySearchResult[] = notifications.map(
		(notification) => ({ kind: "notification", notification })
	);
	const assetResults: IntakeEntrySearchResult[] = assets
		.slice(0, resolveAppConfig().limits.intakeAssetResultLimit)
		.map((asset) => ({ kind: "asset", asset }));

	return [...notificationResults, ...assetResults];
}

export async function executeIntakeEntrySearch(
	sdk: CogniteClient,
	query: string,
	overrides?: Partial<ExecuteIntakeEntrySearchDeps>
): Promise<IntakeEntrySearchData> {
	const deps = { ...defaultExecuteDeps, ...overrides };
	const [assetOutcome, notificationOutcome] = await Promise.allSettled([
		deps.searchAssetsWithAnd(sdk, query),
		deps.searchNotificationsByPrefix(sdk, query),
	]);

	const outcomes = [assetOutcome, notificationOutcome];
	const allFailed = outcomes.every((outcome) => outcome.status === "rejected");
	if (allFailed) {
		throw mergeSearchErrors(
			outcomes.map((outcome) =>
				outcome.status === "rejected" ? outcome.reason : null
			)
		);
	}

	let assets = assetOutcome.status === "fulfilled" ? assetOutcome.value : [];
	const notifications =
		notificationOutcome.status === "fulfilled" ? notificationOutcome.value : [];

	const bothSucceeded =
		assetOutcome.status === "fulfilled" &&
		notificationOutcome.status === "fulfilled";
	if (bothSucceeded && assets.length === 0 && notifications.length === 0) {
		assets = await deps.searchAssetsWithOr(sdk, query);
	}

	const partialFailure: IntakeEntrySearchPartialFailure | undefined =
		assetOutcome.status === "rejected"
			? "assets"
			: notificationOutcome.status === "rejected"
				? "notifications"
				: undefined;

	return {
		results: buildResults(assets, notifications),
		partialFailure,
	};
}

const defaultDependencies = {
	useCogniteSdk,
	executeIntakeEntrySearch,
};

export type IntakeEntrySearchContextType = typeof defaultDependencies;

export const IntakeEntrySearchContext =
	createContext<IntakeEntrySearchContextType>(defaultDependencies);

export function useIntakeEntrySearch() {
	const { useCogniteSdk: useSdk, executeIntakeEntrySearch: executeSearch } =
		useContext(IntakeEntrySearchContext);
	const sdk = useSdk();
	const { searchDebounceMs, searchMinQueryLength, searchStaleTimeMs } =
		resolveAppConfig().limits;
	const [inputQuery, setInputQuery] = useState("");
	const [activeQuery, setActiveQuery] = useState("");
	const timerRef = useRef<ReturnType<typeof setTimeout>>(undefined);

	const scheduleSearch = useCallback(
		(query: string) => {
			clearTimeout(timerRef.current);
			if (query.length < searchMinQueryLength) {
				setActiveQuery("");
				return;
			}
			timerRef.current = setTimeout(() => {
				setActiveQuery(query);
			}, searchDebounceMs);
		},
		[searchDebounceMs, searchMinQueryLength]
	);

	const search = useCallback(
		(query: string) => {
			setInputQuery(query);
			scheduleSearch(query.trim());
		},
		[scheduleSearch]
	);

	const clearSearch = useCallback(() => {
		clearTimeout(timerRef.current);
		setInputQuery("");
		setActiveQuery("");
	}, []);

	useEffect(() => {
		return () => clearTimeout(timerRef.current);
	}, []);

	const {
		data,
		isFetching: isSearching,
		error,
	} = useQuery<IntakeEntrySearchData, Error>({
		queryKey: ["intake-entry-search", activeQuery],
		queryFn: async () => {
			if (!sdk) throw new Error("CogniteClient not available");
			return executeSearch(sdk, activeQuery);
		},
		enabled: Boolean(sdk) && activeQuery.length >= searchMinQueryLength,
		staleTime: searchStaleTimeMs,
		retry: false,
	});

	const partialSearchWarning = data?.partialFailure
		? getIntakeEntryPartialFailureMessage(data.partialFailure)
		: null;

	return {
		results: data?.results ?? [],
		inputQuery,
		activeQuery,
		minQueryLength: searchMinQueryLength,
		partialSearchWarning,
		isSearching,
		error: error ?? null,
		search,
		clearSearch,
	};
}
