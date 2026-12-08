import { Alert, AlertDescription } from "@cognite/aura/components";
import { useState } from "react";
import { Button, Input } from "@/components/ui";

export function AddAssetClassForm({
	onAdd,
}: {
	onAdd: (name: string, description: string) => void;
}) {
	const [name, setName] = useState("");
	const [description, setDescription] = useState("");
	const [error, setError] = useState<string | null>(null);

	return (
		<fieldset className="space-y-2 border-0 p-0">
			<legend className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
				Add asset class
			</legend>
			<div className="flex flex-wrap items-center gap-2">
				<Input
					type="text"
					placeholder="Name"
					className="h-9 min-w-[140px] flex-1 text-sm"
					value={name}
					onChange={(e) => {
						setName(e.target.value);
						setError(null);
					}}
					aria-label="Asset class name"
					aria-required="true"
				/>
				<Input
					type="text"
					placeholder="Description (optional)"
					className="h-9 min-w-[180px] flex-[2] text-sm"
					value={description}
					onChange={(e) => {
						setDescription(e.target.value);
						setError(null);
					}}
					aria-label="Asset class description"
				/>
				<Button
					size="sm"
					className="h-9 shrink-0"
					onClick={() => {
						if (!name.trim()) {
							setError("Asset class name is required.");
							return;
						}
						onAdd(name.trim(), description.trim());
						setName("");
						setDescription("");
						setError(null);
					}}
					aria-label="Add new asset class"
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

export function AssetClassEditForm({
	name: initialName,
	description: initialDescription,
	onSave,
	onCancel,
}: {
	name: string;
	description: string;
	onSave: (name: string, description: string) => void;
	onCancel: () => void;
}) {
	const [name, setName] = useState(initialName);
	const [description, setDescription] = useState(initialDescription);

	return (
		<div className="flex flex-wrap items-center gap-2 py-1">
			<Input
				type="text"
				placeholder="Name"
				className="h-8 min-w-[120px] flex-1 text-sm"
				value={name}
				onChange={(e) => setName(e.target.value)}
				aria-label="Asset class name"
				aria-required="true"
				autoFocus
			/>
			<Input
				type="text"
				placeholder="Description"
				className="h-8 min-w-[160px] flex-[2] text-sm"
				value={description}
				onChange={(e) => setDescription(e.target.value)}
				aria-label="Asset class description"
			/>
			<div className="flex gap-1.5">
				<Button
					size="sm"
					className="h-8"
					onClick={() => {
						if (name.trim()) onSave(name.trim(), description.trim());
					}}
					aria-label="Save asset class changes"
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
