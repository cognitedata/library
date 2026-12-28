import { ErrorAlert } from "@/components/ui/ErrorAlert";

interface RcaAnalysisErrorStateProps {
	message: string;
	onRetry: () => void;
}

export function RcaAnalysisErrorState({
	message,
	onRetry,
}: RcaAnalysisErrorStateProps) {
	return (
		<div className="flex min-h-0 flex-1 items-center justify-center overflow-y-auto p-8">
			<ErrorAlert
				message={message}
				onRetry={onRetry}
				centered
				className="w-full max-w-md"
			/>
		</div>
	);
}
