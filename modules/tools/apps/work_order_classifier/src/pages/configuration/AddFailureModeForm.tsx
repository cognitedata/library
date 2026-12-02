import { Alert, AlertDescription } from "@cognite/aura/components";
import { useState } from "react";
import { Button, Input } from "@/components/ui";
import { slugifyExternalId, validateExternalId } from "./failureModeExternalId";
import { parseRelevantAssetClasses } from "./parseRelevantAssetClasses";

export function AddFailureModeForm({
	onAdd,
}: {
	/** Returns an error message when the failure mode is rejected, otherwise null. */
	onAdd: (
		name: string,
		description: string,
		relevantAssetClasses: string[],
		externalId: string
	) => string | null;
}) {
	const [name, setName] = useState("");
	const [externalId, setExternalId] = useState("");
	const [isExternalIdEdited, setIsExternalIdEdited] = useState(false);
	const [description, setDescription] = useState("");
	const [relevantStr, setRelevantStr] = useState("");
	const [error, setError] = useState<string | null>(null);

	return (
		<fieldset className="space-y-2 border-0 p-0">
			<legend className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
				Add failure mode
			</legend>
			<div className="flex flex-wrap items-center gap-2">
				<Input
					type="text"
					placeholder="Name"
					className="h-9 min-w-[120px] flex-1 text-sm"
					value={name}
					onChange={(e) => {
						setName(e.target.value);
						if (!isExternalIdEdited) {
							setExternalId(slugifyExternalId(e.target.value));
						}
						setError(null);
					}}
					aria-label="Failure mode name"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="External ID"
					className="h-9 min-w-[120px] flex-1 text-sm"
					value={externalId}
					onChange={(e) => {
						setExternalId(e.target.value);
						setIsExternalIdEdited(true);
						setError(null);
					}}
					aria-label="Failure mode external ID"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="Description"
					className="h-9 min-w-[140px] flex-1 text-sm"
					value={description}
					onChange={(e) => {
						setDescription(e.target.value);
						setError(null);
					}}
					aria-label="Failure mode description"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="Asset classes (comma-separated)"
					className="h-9 min-w-[180px] flex-1 text-sm"
					value={relevantStr}
					onChange={(e) => setRelevantStr(e.target.value)}
					aria-label="Relevant asset classes, comma-separated"
				/>
				<Button
					size="sm"
					className="h-9 shrink-0"
					onClick={() => {
						if (!name.trim() || !description.trim()) {
							setError("Name and description are required.");
							return;
						}
						const idError = validateExternalId(externalId);
						if (idError) {
							setError(idError);
							return;
						}
						const addError = onAdd(
							name.trim(),
							description.trim(),
							parseRelevantAssetClasses(relevantStr),
							externalId.trim()
						);
						if (addError) {
							setError(addError);
							return;
						}
						setName("");
						setExternalId("");
						setIsExternalIdEdited(false);
						setDescription("");
						setRelevantStr("");
						setError(null);
					}}
					aria-label="Add new failure mode"
				>
					Add
				</Button>
			</div>
			{error && (
				<Alert variant="warning" aria-live="polite">
					<AlertDescription>{error}</AlertDescription>
				</Alert>
			)}
		</fieldset>
	);
}
