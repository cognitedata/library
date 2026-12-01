import { useState } from "react";
import { Button, Input } from "@/components/ui";
import { parseRelevantAssetClasses } from "./parseRelevantAssetClasses";

export function FailureModeEditForm({
	name: initialName,
	description: initialDescription,
	relevantAssetClasses: initialRelevant,
	onSave,
	onCancel,
}: {
	name: string;
	description: string;
	relevantAssetClasses: string[];
	onSave: (
		name: string,
		description: string,
		relevantAssetClasses: string[]
	) => void;
	onCancel: () => void;
}) {
	const [name, setName] = useState(initialName);
	const [description, setDescription] = useState(initialDescription);
	const [relevantStr, setRelevantStr] = useState(initialRelevant.join(", "));

	return (
		<div className="flex flex-wrap items-center gap-2 py-1">
			<Input
				type="text"
				placeholder="Name"
				className="h-8 min-w-[110px] flex-1 text-sm"
				value={name}
				onChange={(e) => setName(e.target.value)}
				aria-required="true"
				autoFocus
			/>
			<Input
				type="text"
				placeholder="Description"
				className="h-8 min-w-[130px] flex-1 text-sm"
				value={description}
				onChange={(e) => setDescription(e.target.value)}
				aria-required="true"
			/>
			<Input
				type="text"
				placeholder="Asset classes (comma-separated)"
				className="h-8 min-w-[160px] flex-1 text-sm"
				value={relevantStr}
				onChange={(e) => setRelevantStr(e.target.value)}
			/>
			<div className="flex gap-1.5">
				<Button
					size="sm"
					className="h-8"
					onClick={() => {
						if (name.trim() && description.trim()) {
							onSave(
								name.trim(),
								description.trim(),
								parseRelevantAssetClasses(relevantStr)
							);
						}
					}}
					aria-label="Save failure mode changes"
				>
					Save
				</Button>
				<Button variant="outline" size="sm" className="h-8" onClick={onCancel}>
					Cancel
				</Button>
			</div>
		</div>
	);
}
