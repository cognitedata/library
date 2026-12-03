/**
 * Table header row for work order list: Work order text | Asset class | Action
 */

export function WorkOrderTableHeader() {
	return (
		<tr className="grid grid-cols-[1fr_1fr_96px] gap-4 border-b border-border bg-background px-2 py-4 text-[10px] font-bold uppercase tracking-widest text-muted-foreground">
			<th scope="col" className="flex min-w-0 items-center text-left font-bold">
				Work order text
			</th>
			<th scope="col" className="flex items-center text-left font-bold">
				Asset class
			</th>
			<th
				scope="col"
				className="flex items-center justify-center text-left font-bold"
			>
				Action
			</th>
		</tr>
	);
}
