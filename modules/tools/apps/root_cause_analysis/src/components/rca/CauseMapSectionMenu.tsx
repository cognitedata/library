import { IconDots } from "@tabler/icons-react";
import { useCallback, useRef, useState } from "react";

import { useOutsideClick } from "./useOutsideClick";

export function CauseMapSectionMenu({
	showRejected,
	onToggleRejected,
}: {
	showRejected: boolean;
	onToggleRejected: () => void;
}) {
	const [open, setOpen] = useState(false);
	const menuRef = useRef<HTMLDivElement>(null);

	const closeMenu = useCallback(() => setOpen(false), []);
	useOutsideClick(menuRef, open, closeMenu);

	return (
		<div className="relative" ref={menuRef}>
			<button
				type="button"
				onClick={() => setOpen((p) => !p)}
				className="p-0.5 rounded hover:bg-muted/60 text-muted-foreground/50 hover:text-muted-foreground transition-colors cursor-pointer"
			>
				<IconDots className="w-3.5 h-3.5" />
			</button>
			{open && (
				<div className="absolute right-0 top-full mt-1 z-20 bg-background border border-border rounded-md shadow-lg py-1 min-w-[120px]">
					<button
						type="button"
						className="w-full text-left px-3 py-1.5 text-xs text-foreground hover:bg-muted/40 transition-colors"
						onClick={() => {
							onToggleRejected();
							setOpen(false);
						}}
					>
						{showRejected ? "Hide rejected" : "View all"}
					</button>
				</div>
			)}
		</div>
	);
}
