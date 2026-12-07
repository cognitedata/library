import {
	Accordion,
	AccordionContent,
	AccordionItem,
	AccordionTrigger,
} from "@cognite/aura/components/accordion";
import { Badge } from "@cognite/aura/components/badge";
import { Button } from "@cognite/aura/components/button";
import {
	Tooltip,
	TooltipContent,
	TooltipTrigger,
} from "@cognite/aura/components/tooltip";
import { IconArrowBackUp, IconX } from "@tabler/icons-react";
import type { ReactNode } from "react";
import { useEffect, useRef } from "react";

import { EvidencePreviewContent } from "@/components/evidence/EvidencePreviewContent";
import { resolveEvidenceTabUi } from "@/components/evidence/evidenceTabUi";
import {
	ghostIconButtonClassName,
	OpenInFusionLink,
} from "@/components/evidence/OpenInFusionLink";
import {
	type EvidencePreviewTarget,
	type EvidenceTab,
	previewKey,
} from "@/hooks/useEvidencePreview";
import {
	type EvidenceWorkbenchViewModel,
	useEvidenceWorkbenchViewModel,
} from "@/hooks/useEvidenceWorkbenchViewModel";
import { cn } from "@/lib/utils";
import {
	buildEvidencePreviewTarget,
	getRefResourceDefByTabKind,
	type InstanceRef,
	type ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import {
	evidenceTabToSourceRefType,
	getSourceRefBadgeIconClassName,
} from "@/services/sourceRefBadgeStyles";
import type { RelatedAssetRef } from "@/types/evidence";
import type { EvidenceKind } from "@/utils/curateEvidence";
import { getEvidencePreviewFusionUrl } from "@/utils/evidenceFusionUrl";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

function EvidenceRow({
	title,
	subtitle,
	description,
	icon,
	selected,
	removed,
	onSelect,
	onRemove,
	onRestore,
	previewTarget,
	previewLayout = "external",
	fusionUrl,
}: {
	title: string;
	subtitle: string;
	description?: string;
	icon: ReactNode;
	selected: boolean;
	removed: boolean;
	onSelect: () => void;
	onRemove?: () => void;
	onRestore?: () => void;
	previewTarget: EvidencePreviewTarget;
	previewLayout?: "external" | "inline";
	fusionUrl?: string | null;
}) {
	return (
		<li
			data-evidence-preview-key={previewKey(previewTarget)}
			className={cn(
				"flex flex-col",
				selected && "bg-primary/5",
				removed && "opacity-60"
			)}
		>
			<div className="px-4 py-3">
				<div className="flex items-start gap-3">
					<span className="mt-0.5 shrink-0 text-muted-foreground">{icon}</span>
					<div className="min-w-0 flex-1">
						<button
							type="button"
							onClick={onSelect}
							className="w-full text-left"
						>
							<p className="truncate text-sm font-medium text-foreground">
								{title}
							</p>
							<p className="truncate text-xs text-muted-foreground">
								{subtitle}
							</p>
							{description && (
								<p className="mt-1 line-clamp-2 text-xs text-muted-foreground">
									{description}
								</p>
							)}
						</button>
						{previewLayout === "inline" && selected && (
							<div className="mt-2">
								{fusionUrl ? (
									<div className="mb-2 flex justify-end">
										<OpenInFusionLink href={fusionUrl} />
									</div>
								) : null}
								<EvidencePreviewContent preview={previewTarget} />
							</div>
						)}
					</div>
					{onRemove &&
						onRestore &&
						(removed ? (
							<Tooltip>
								<TooltipTrigger
									render={
										<Button
											type="button"
											variant="ghost"
											size="icon"
											onClick={onRestore}
											aria-label="Use in RCA"
											className={ghostIconButtonClassName}
										>
											<IconArrowBackUp className="size-4" aria-hidden />
										</Button>
									}
								/>
								<TooltipContent>Use in RCA</TooltipContent>
							</Tooltip>
						) : (
							<Button
								type="button"
								variant="ghost"
								size="icon"
								onClick={onRemove}
								aria-label="Remove from investigation"
								className={ghostIconButtonClassName}
							>
								<IconX className="size-4" aria-hidden />
							</Button>
						))}
				</div>
			</div>
		</li>
	);
}

function FlatEvidenceList({
	items,
	allItems,
	kind,
	emptyLabel,
	cacheKey,
	renderIcon,
	previewLayout,
	allowCuration,
	curationAction,
	viewModel,
}: {
	items: InstanceRef[] | RelatedAssetRef[];
	allItems: InstanceRef[] | RelatedAssetRef[];
	kind: EvidenceKind;
	emptyLabel: string;
	cacheKey: string;
	renderIcon: (item: InstanceRef | RelatedAssetRef) => ReactNode;
	previewLayout: "external" | "inline";
	allowCuration: boolean;
	curationAction?: ReactNode;
	viewModel: EvidenceWorkbenchViewModel;
}) {
	if (allItems.length === 0) {
		return <p className="text-sm text-muted-foreground">{emptyLabel}</p>;
	}

	return (
		<div className="flex flex-col gap-3 px-4">
			{(allowCuration || curationAction) && (
				<div
					className="relative flex min-h-10 items-center gap-3 py-1"
					data-testid="evidence-curation-controls"
				>
					{allowCuration ? (
						<EvidenceIncludeControl
							label={
								kind === "assets"
									? "Related assets"
									: resolveEvidenceTabUi(kind).label
							}
							items={allItems}
							cacheKey={cacheKey}
							kind={kind}
							isEvidenceRemoved={viewModel.isEvidenceRemoved}
							includeAll
							showCount
							onToggle={(include) =>
								viewModel.toggleAllFlatItems(kind, allItems, include)
							}
						/>
					) : (
						<span />
					)}
					{curationAction && (
						<div className="absolute right-0 top-1/2 z-10 -translate-y-1/2">
							{curationAction}
						</div>
					)}
				</div>
			)}
			<ul
				className="divide-y divide-border rounded-lg border"
				style={{ borderColor: "var(--border)" }}
			>
				{items.map((item) => {
					const key = evidenceItemKey(item.space, item.externalId);
					const removed =
						allowCuration && viewModel.isEvidenceRemoved(cacheKey, kind, key);
					const previewTarget = buildEvidencePreviewTarget(kind, item);
					const fusionUrl = getEvidencePreviewFusionUrl(previewTarget);

					return (
						<EvidenceRow
							key={key}
							title={item.name ?? item.externalId}
							subtitle={item.externalId}
							description={item.description}
							icon={renderIcon(item)}
							selected={viewModel.isPreviewOpen(previewTarget)}
							removed={removed}
							onSelect={() => viewModel.togglePreview(previewTarget)}
							onRemove={
								allowCuration
									? () => viewModel.removeFlatItem(kind, key)
									: undefined
							}
							onRestore={
								allowCuration
									? () => viewModel.restoreFlatItem(kind, key)
									: undefined
							}
							previewTarget={previewTarget}
							previewLayout={previewLayout}
							fusionUrl={fusionUrl}
						/>
					);
				})}
			</ul>
		</div>
	);
}

function FilesByCategoryList({
	allFiles,
	cacheKey,
	previewLayout,
	allowCuration,
	viewModel,
}: {
	allFiles: InstanceRef[];
	cacheKey: string;
	previewLayout: "external" | "inline";
	allowCuration: boolean;
	viewModel: EvidenceWorkbenchViewModel;
}) {
	const { emptyLabel, icon: FileIcon } = resolveEvidenceTabUi("files");
	const fileIconClassName = cn(
		"size-4",
		getSourceRefBadgeIconClassName("file")
	);

	if (allFiles.length === 0) {
		return <p className="text-sm text-muted-foreground">{emptyLabel}</p>;
	}

	return (
		<Accordion
			type="multiple"
			value={viewModel.visibleOpenFileSections}
			onValueChange={viewModel.setOpenFileSections}
			className="space-y-4"
		>
			{viewModel.fileCategoryRows.map((row) => (
				<AccordionItem key={row.key} value={row.key}>
					<div className="flex items-center gap-2">
						<AccordionTrigger aria-label={row.label} className="min-w-0 flex-1">
							<span className="min-w-0 truncate text-xs font-semibold uppercase tracking-wide text-(--app-header-background)">
								{row.label}
							</span>
							<Badge variant="secondary" className="shrink-0">
								{(() => {
									const selectedCount = row.files.filter(
										(file) =>
											!viewModel.isEvidenceRemoved(
												cacheKey,
												"files",
												evidenceItemKey(file.space, file.externalId)
											)
									).length;
									return selectedCount < row.files.length
										? `${selectedCount}/${row.files.length}`
										: row.files.length;
								})()}
							</Badge>
						</AccordionTrigger>
						{allowCuration && (
							<EvidenceIncludeControl
								label={row.label}
								items={row.files}
								cacheKey={cacheKey}
								kind="files"
								isEvidenceRemoved={viewModel.isEvidenceRemoved}
								onToggle={(include) =>
									viewModel.toggleFileCategory(row.files, include)
								}
							/>
						)}
					</div>
					<AccordionContent>
						<ul
							className="divide-y divide-border rounded-lg border"
							style={{ borderColor: "var(--border)" }}
						>
							{row.files
								.filter((file) =>
									viewModel.visibleFileKeys.has(
										evidenceItemKey(file.space, file.externalId)
									)
								)
								.map((file) => {
									const key = evidenceItemKey(file.space, file.externalId);
									const removed =
										allowCuration &&
										viewModel.isEvidenceRemoved(cacheKey, "files", key);
									const previewTarget = buildEvidencePreviewTarget(
										"files",
										file
									);
									const fusionUrl = getEvidencePreviewFusionUrl(previewTarget);

									return (
										<EvidenceRow
											key={key}
											title={file.name ?? file.externalId}
											subtitle={file.externalId}
											description={file.description}
											icon={
												<FileIcon className={fileIconClassName} aria-hidden />
											}
											selected={viewModel.isPreviewOpen(previewTarget)}
											removed={removed}
											onSelect={() => viewModel.togglePreview(previewTarget)}
											onRemove={
												allowCuration
													? () => viewModel.removeFileItem(key)
													: undefined
											}
											onRestore={
												allowCuration
													? () => viewModel.restoreFileItem(key)
													: undefined
											}
											previewTarget={previewTarget}
											previewLayout={previewLayout}
											fusionUrl={fusionUrl}
										/>
									);
								})}
						</ul>
					</AccordionContent>
				</AccordionItem>
			))}
		</Accordion>
	);
}

function EvidenceIncludeControl({
	label,
	items,
	cacheKey,
	kind,
	isEvidenceRemoved,
	includeAll = false,
	showCount = false,
	onToggle,
}: {
	label: string;
	items: InstanceRef[] | RelatedAssetRef[];
	cacheKey: string;
	isEvidenceRemoved: (
		cacheKey: string,
		kind: EvidenceKind,
		itemKey: string
	) => boolean;
	kind: EvidenceKind;
	includeAll?: boolean;
	showCount?: boolean;
	onToggle: (include: boolean) => void;
}) {
	const checkboxRef = useRef<HTMLInputElement>(null);
	const selectedCount = items.filter(
		(file) =>
			!isEvidenceRemoved(
				cacheKey,
				kind,
				evidenceItemKey(file.space, file.externalId)
			)
	).length;
	const isPartial = selectedCount > 0 && selectedCount < items.length;

	useEffect(() => {
		if (checkboxRef.current) {
			checkboxRef.current.indeterminate = isPartial;
		}
	}, [isPartial]);

	return (
		<label className="flex shrink-0 items-center gap-1.5 pr-2 text-xs text-muted-foreground">
			<input
				ref={checkboxRef}
				type="checkbox"
				checked={selectedCount === items.length}
				onChange={(event) => onToggle(event.target.checked)}
				aria-label={`Include ${includeAll ? "all " : ""}${label} in RCA`}
				className="h-3.5 w-3.5 rounded border-border accent-primary"
			/>
			<span className="sr-only">
				Include {includeAll ? "all " : ""}
				{label} in RCA
			</span>
			{showCount && (
				<Tooltip>
					<TooltipTrigger
						render={
							<Badge variant="secondary">
								{selectedCount}/{items.length}
							</Badge>
						}
					/>
					<TooltipContent>
						{selectedCount} of {items.length} available {label.toLowerCase()}{" "}
						will be used in the root cause analysis.
					</TooltipContent>
				</Tooltip>
			)}
		</label>
	);
}

function ShowRemovedEvidenceControl({
	showRemoved,
	onChange,
}: {
	showRemoved: boolean;
	onChange: (showRemoved: boolean) => void;
}) {
	return (
		<Tooltip key={showRemoved ? "hide-removed" : "show-removed"}>
			<TooltipTrigger
				render={
					<Button
						variant="outline"
						aria-label={
							showRemoved ? "Show only included evidence" : "Show all evidence"
						}
						onClick={() => onChange(!showRemoved)}
					>
						{showRemoved ? "Show only included evidence" : "Show all evidence"}
					</Button>
				}
			/>
			<TooltipContent>
				{showRemoved
					? "Shows only evidence included in the RCA."
					: "Shows included and excluded evidence. Excluded evidence remains out of the RCA."}
			</TooltipContent>
		</Tooltip>
	);
}

export type { EvidenceTab };

export interface EvidenceWorkbenchProps {
	cacheKey: string;
	evidence: ParsedEvidence;
	activeTab: EvidenceTab;
	showRemoved?: boolean;
	onShowRemovedChange?: (showRemoved: boolean) => void;
	previewLayout?: "external" | "inline";
	allowCuration?: boolean;
}

export function EvidenceWorkbench({
	cacheKey,
	evidence,
	activeTab,
	showRemoved = false,
	onShowRemovedChange,
	previewLayout = "external",
	allowCuration = true,
}: EvidenceWorkbenchProps) {
	const viewModel = useEvidenceWorkbenchViewModel({
		cacheKey,
		evidence,
		activeTab,
		showRemoved,
	});

	const listProps = { cacheKey, previewLayout, allowCuration, viewModel };
	const activeTabIconClassName = cn(
		"size-4",
		getSourceRefBadgeIconClassName(evidenceTabToSourceRefType(activeTab))
	);
	const showRemovedControl =
		viewModel.activeTabRemovedCount > 0 && onShowRemovedChange ? (
			<ShowRemovedEvidenceControl
				showRemoved={showRemoved}
				onChange={onShowRemovedChange}
			/>
		) : null;

	let tabContent: ReactNode;
	if (activeTab === "assets") {
		const tabUi = resolveEvidenceTabUi("assets");
		tabContent = (
			<FlatEvidenceList
				items={viewModel.displayEvidence.assets}
				allItems={evidence.assets}
				kind="assets"
				emptyLabel={tabUi.emptyLabel}
				renderIcon={(item) => {
					const relatedAsset = item as RelatedAssetRef;
					return (
						<tabUi.icon
							className={cn(
								"size-4",
								getSourceRefBadgeIconClassName(relatedAsset.type)
							)}
							aria-hidden
							data-type={relatedAsset.type}
						/>
					);
				}}
				curationAction={showRemovedControl}
				{...listProps}
			/>
		);
	} else {
		const def = getRefResourceDefByTabKind(activeTab);
		if (!def) {
			return null;
		}

		const tabUi = resolveEvidenceTabUi(activeTab);

		if (
			"customPluginId" in def.preview &&
			def.preview.customPluginId === "file"
		) {
			tabContent = (
				<FilesByCategoryList allFiles={evidence[def.id]} {...listProps} />
			);
		} else {
			tabContent = (
				<FlatEvidenceList
					items={viewModel.displayEvidence[def.id]}
					allItems={evidence[def.id]}
					kind={def.id}
					emptyLabel={tabUi.emptyLabel}
					renderIcon={() => (
						<tabUi.icon className={activeTabIconClassName} aria-hidden />
					)}
					curationAction={showRemovedControl}
					{...listProps}
				/>
			);
		}
	}

	return (
		<div className="relative flex min-h-0 flex-col gap-3">
			{activeTab === "files" && showRemovedControl && (
				<div className="absolute right-0 top-0 z-10">{showRemovedControl}</div>
			)}
			<div className="min-h-0">{tabContent}</div>
		</div>
	);
}
