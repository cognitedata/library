import { AlertTriangle, RefreshCw } from "lucide-react";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import {
	Dialog,
	DialogContent,
	DialogHeader,
	DialogTitle,
} from "@/components/ui/dialog";

interface TestsRefreshErrorDialogProps {
	/** Failure message; the dialog is open while this is set. */
	message: string | null;
	onRetry: () => void;
	onClose: () => void;
	title?: string;
}

/** Modal shown when refreshing a page fails. */
export function TestsRefreshErrorDialog({
	message,
	onRetry,
	onClose,
	title = "Failed to refresh tests",
}: TestsRefreshErrorDialogProps) {
	return (
		<Dialog open={message !== null} onOpenChange={(open) => !open && onClose()}>
			<DialogContent className="max-w-lg">
				<DialogHeader>
					<DialogTitle className="flex items-center gap-2">
						<AlertTriangle className="h-5 w-5 text-amber-600" />
						{title}
					</DialogTitle>
				</DialogHeader>
				<Alert variant="warning" className="mt-0">
					<AlertDescription className="text-left">{message}</AlertDescription>
				</Alert>
				<div className="flex justify-end gap-2">
					<Button variant="outline" onClick={onClose}>
						Close
					</Button>
					<Button onClick={onRetry}>
						<RefreshCw className="h-4 w-4 mr-2" />
						Retry
					</Button>
				</div>
			</DialogContent>
		</Dialog>
	);
}
