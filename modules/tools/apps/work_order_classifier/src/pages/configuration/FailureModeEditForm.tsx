import { useState } from "react";
import { Button, Input } from "@/components/ui";
import { validateExternalId } from "./failureModeExternalId";
import { parseRelevantAssetClasses } from "./parseRelevantAssetClasses";

export function FailureModeEditForm({
	name: initialName,
	externalId: initialExternalId,
	description: initialDescription,
	relevantAssetClasses: initialRelevant,
	onSave,
	onCancel,
}: {
	name: string;
	externalId: string;
	description: string;
	relevantAssetClasses: string[];
	/** Returns an error message when the edit is rejected, otherwise null. */
	onSave: (
		name: string,
		description: string,
		relevantAssetClasses: string[],
		externalId: string
	) => string | null;
	onCancel: () => void;
}) {
	const [name, setName] = useState(initialName);
	const [externalId, setExternalId] = useState(initialExternalId);
	const [description, setDescription] = useState(initialDescription);
	const [relevantStr, setRelevantStr] = useState(initialRelevant.join(", "));
	const [error, setError] = useState<string | null>(null);

	const handleSave = () => {
		if (!name.trim() || !description.trim()) {
			setError("Name and description must not be blank.");
			return;
		}
		const idError = validateExternalId(externalId);
		if (idError) {
			setError(idError);
			return;
		}
		setError(
			onSave(
				name.trim(),
				description.trim(),
				parseRelevantAssetClasses(relevantStr),
				externalId.trim()
			)
		);
	};

	return (
		<div className="space-y-1 py-1">
			<div className="flex flex-wrap items-center gap-2">
				<Input
					type="text"
					placeholder="Name"
					className="h-8 min-w-[110px] flex-1 text-sm"
					value={name}
					onChange={(e) => setName(e.target.value)}
					aria-label="Failure mode name"
					aria-required="true"
					autoFocus
				/>
				<Input
					type="text"
					placeholder="External ID"
					className="h-8 min-w-[110px] flex-1 text-sm"
					value={externalId}
					onChange={(e) => setExternalId(e.target.value)}
					aria-label="Failure mode external ID"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="Description"
					className="h-8 min-w-[130px] flex-1 text-sm"
					value={description}
					onChange={(e) => setDescription(e.target.value)}
					aria-label="Failure mode description"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="Asset classes (comma-separated)"
					className="h-8 min-w-[160px] flex-1 text-sm"
					value={relevantStr}
					onChange={(e) => setRelevantStr(e.target.value)}
					aria-label="Relevant asset classes"
				/>
				<div className="flex gap-1.5">
					<Button
						size="sm"
						className="h-8"
						onClick={handleSave}
						aria-label="Save failure mode changes"
					>
						Save
					</Button>
					<Button
						variant="outline"
						size="sm"
						className="h-8"
						onClick={onCancel}
					>
						Cancel
					</Button>
				</div>
			</div>
			{error && (
				<p role="alert" className="text-sm text-destructive">
					{error}
				</p>
			)}
		</div>
	);
}
