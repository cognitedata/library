/**
 * Work order display and classification helpers.
 */

import type { WorkOrder } from "../types";

/** Build full text used for classification (name + text). */
export function getWorkOrderText(workOrder: WorkOrder): string {
	const name = (workOrder.name ?? "").trim();
	const text = (workOrder.text ?? "").trim();
	return name ? (text ? `${name}\n${text}` : name) : text;
}

/** Whether the work order has a specified (non-unknown) asset class. */
function isAssetClassSpecified(workOrder: WorkOrder): boolean {
	const ac = workOrder.asset_class;
	return Boolean(ac && ac !== "Unknown" && String(ac).trim() !== "");
}

/** Asset class to use for classification (specified value or "Unknown"). */
export function getAssetClassForClassification(workOrder: WorkOrder): string {
	const ac = workOrder.asset_class;
	return ac && isAssetClassSpecified(workOrder) ? ac : "Unknown";
}
