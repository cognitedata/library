import type { ChangeEvent } from "react";
import { Card, CardContent } from "@/components/ui/card";
import type {
	DataTypeName,
	GeneratedSummary,
	SummaryContents,
} from "@/types/operations";
import type { SummaryGenerationProgressUpdate } from "@/utils/summaryGenerationTypes";
import type { SavedPdfInfo } from "../SummaryResultPanel";
import { CreateSummaryFeedback } from "./CreateSummaryFeedback";
import { CreateSummaryFieldGroups } from "./CreateSummaryFieldGroups";
import { CreateSummaryHeader } from "./CreateSummaryHeader";

export { SummariesListFilters } from "./summaries-list-filters";

export interface SummariesCreateFormProps {
	hasSelectedAgent: boolean;
	agentError: string | null;
	onRetryAgent?: () => void;
	generationError: string | null;
	periodStart: Date;
	periodEnd: Date;
	formatDateForInput: (date: Date) => string;
	onStartDateChange: (event: ChangeEvent<HTMLInputElement>) => void;
	onEndDateChange: (event: ChangeEvent<HTMLInputElement>) => void;
	endDateAdjusted?: boolean;
	enabledDataTypes: string[];
	summaryContents: SummaryContents;
	onToggleContent: (dataType: DataTypeName) => void;
	daysSelected: number;
	isGenerating: boolean;
	onCancel: () => void;
	onGenerate: () => void;
	selectedCount: number;
	progress: SummaryGenerationProgressUpdate;
	elapsedSeconds: number;
	showSummary: boolean;
	generatedSummary: GeneratedSummary | null;
	savedPdfInfo: SavedPdfInfo | null;
	onDownload: () => void;
	onClose: () => void;
}

export function SummariesCreateForm({
	hasSelectedAgent,
	agentError,
	onRetryAgent,
	generationError,
	periodStart,
	periodEnd,
	formatDateForInput,
	onStartDateChange,
	onEndDateChange,
	endDateAdjusted,
	enabledDataTypes,
	summaryContents,
	onToggleContent,
	daysSelected,
	isGenerating,
	onCancel,
	onGenerate,
	selectedCount,
	progress,
	elapsedSeconds,
	showSummary,
	generatedSummary,
	savedPdfInfo,
	onDownload,
	onClose,
}: SummariesCreateFormProps) {
	return (
		<Card className="border border-primary/20">
			<CardContent className="w-full items-center! space-y-4">
				<CreateSummaryHeader
					hasSelectedAgent={hasSelectedAgent}
					agentError={agentError}
					onRetryAgent={onRetryAgent}
					generationError={generationError}
					onClose={onClose}
				/>
				<CreateSummaryFieldGroups
					startDate={formatDateForInput(periodStart)}
					endDate={formatDateForInput(periodEnd)}
					onStartDateChange={onStartDateChange}
					onEndDateChange={onEndDateChange}
					endDateAdjusted={endDateAdjusted}
					enabledDataTypes={enabledDataTypes}
					summaryContents={summaryContents}
					onToggleContent={onToggleContent}
					daysSelected={daysSelected}
					isGenerating={isGenerating}
					hasSelectedAgent={hasSelectedAgent}
					selectedCount={selectedCount}
					onCancel={onCancel}
					onGenerate={onGenerate}
				/>
				<CreateSummaryFeedback
					isGenerating={isGenerating}
					progress={progress}
					elapsedSeconds={elapsedSeconds}
					showSummary={showSummary}
					generatedSummary={generatedSummary}
					periodStart={periodStart}
					periodEnd={periodEnd}
					summaryContents={summaryContents}
					savedPdfInfo={savedPdfInfo}
					isSaving={false}
					onDownload={onDownload}
					saveError={null}
				/>
			</CardContent>
		</Card>
	);
}
