import {
	AlertDialog,
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
} from "@/components/ui";

export function ConfigConfirmDialogs({
	showLoadDialog,
	setShowLoadDialog,
	onLoad,
	showResetDialog,
	setShowResetDialog,
	onReset,
}: {
	showLoadDialog: boolean;
	setShowLoadDialog: (open: boolean) => void;
	onLoad: () => void;
	showResetDialog: boolean;
	setShowResetDialog: (open: boolean) => void;
	onReset: () => void;
}) {
	return (
		<>
			<AlertDialog open={showLoadDialog} onOpenChange={setShowLoadDialog}>
				<AlertDialogContent>
					<AlertDialogHeader>
						<AlertDialogTitle>
							Load configuration from Cognite?
						</AlertDialogTitle>
						<AlertDialogDescription>
							This will overwrite your current settings with the configuration
							stored in Cognite Data Fusion.
						</AlertDialogDescription>
					</AlertDialogHeader>
					<AlertDialogFooter>
						<AlertDialogCancel>Cancel</AlertDialogCancel>
						<AlertDialogAction
							onClick={() => {
								setShowLoadDialog(false);
								onLoad();
							}}
						>
							Load
						</AlertDialogAction>
					</AlertDialogFooter>
				</AlertDialogContent>
			</AlertDialog>

			<AlertDialog open={showResetDialog} onOpenChange={setShowResetDialog}>
				<AlertDialogContent>
					<AlertDialogHeader>
						<AlertDialogTitle>Reset configuration?</AlertDialogTitle>
						<AlertDialogDescription>
							Your current settings will be discarded. The configuration will be
							reloaded from Cognite, or fall back to the sample configuration if
							unavailable.
						</AlertDialogDescription>
					</AlertDialogHeader>
					<AlertDialogFooter>
						<AlertDialogCancel>Cancel</AlertDialogCancel>
						<AlertDialogAction
							onClick={onReset}
							className="bg-destructive text-white hover:bg-destructive/90"
						>
							Reset
						</AlertDialogAction>
					</AlertDialogFooter>
				</AlertDialogContent>
			</AlertDialog>
		</>
	);
}
