import {
	IconBrain,
	IconCalculator,
	IconDatabase,
	IconFileText,
} from "@tabler/icons-react";
import type { ComponentType } from "react";

import type { Page } from "@/types/navigation";

export interface WorkflowStep {
	id: string;
	label: string;
	page: Page;
	icon: ComponentType<{ className?: string }>;
}

export const INVESTIGATION_STEPS: WorkflowStep[] = [
	{
		id: "equipment",
		label: "Equipment Overview",
		page: "equipment-overview",
		icon: IconCalculator,
	},
	{
		id: "data",
		label: "Data Retrieval",
		page: "data-retrieval",
		icon: IconDatabase,
	},
	{
		id: "rca",
		label: "RCA Analysis",
		page: "analysis-rca",
		icon: IconBrain,
	},
	{
		id: "report",
		label: "Report Export",
		page: "report-generation",
		icon: IconFileText,
	},
];

const CHEVRON_SLANT = 14;

export function chevronClipPath(
	isFirst: boolean,
	isLast: boolean
): string | undefined {
	if (isFirst && isLast) return undefined;
	if (isFirst) {
		return `polygon(0 0, calc(100% - ${CHEVRON_SLANT}px) 0, 100% 50%, calc(100% - ${CHEVRON_SLANT}px) 100%, 0 100%)`;
	}
	if (isLast) {
		return `polygon(0 0, 100% 0, 100% 100%, 0 100%, ${CHEVRON_SLANT}px 50%)`;
	}
	return `polygon(0 0, calc(100% - ${CHEVRON_SLANT}px) 0, 100% 50%, calc(100% - ${CHEVRON_SLANT}px) 100%, 0 100%, ${CHEVRON_SLANT}px 50%)`;
}
