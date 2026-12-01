/**
 * Navigation Component
 *
 * Main navigation header for the application.
 */

import { Moon, Settings, Sun } from "lucide-react";
import CogniteLogoBlack from "@/assets/Cognite_Logomark_Black.svg";
import CogniteLogoWhite from "@/assets/Cognite_Logomark_White.svg";
import { Button, Separator } from "@/components/ui";
import { useNavigation } from "@/contexts/NavigationContext";
import { useDarkMode } from "@/hooks/useDarkMode";
import { cn } from "@/utils/ui";

export function Navigation() {
	const { currentPage, navigate } = useNavigation();
	const { isDark, toggle: toggleTheme } = useDarkMode();

	return (
		<header
			data-testid="navbar"
			className="sticky top-0 z-40 flex h-14 w-full items-center border-b border-border bg-background px-4"
		>
			<Button
				type="button"
				variant="ghost"
				data-testid="navbar-brand"
				onClick={() => navigate("classifier")}
				className="h-auto px-1"
				aria-label="Go to Work Order Classifier home"
			>
				<img
					src={isDark ? CogniteLogoWhite : CogniteLogoBlack}
					alt="Cognite"
					className="h-8 w-auto"
				/>
			</Button>

			<Separator orientation="vertical" className="mx-4 h-6" />

			<div className="min-w-0">
				<p className="whitespace-nowrap text-sm font-semibold leading-tight">
					Work Order Classifier
				</p>
				<p className="whitespace-nowrap text-xs leading-tight text-muted-foreground">
					Classify work orders by failure mode using AI
				</p>
			</div>

			<div className="ml-auto flex items-center gap-2 pl-4">
				<Button
					variant={currentPage === "configuration" ? "default" : "outline"}
					size="default"
					onClick={() => navigate("configuration")}
					aria-pressed={currentPage === "configuration"}
				>
					<Settings className="size-4" aria-hidden />
					Configuration
				</Button>
				<Button
					type="button"
					variant="outline"
					onClick={toggleTheme}
					aria-label={isDark ? "Switch to light mode" : "Switch to dark mode"}
					className="h-9 gap-0 border-border bg-muted px-[3px] hover:bg-muted"
				>
					<span
						className={cn(
							"flex size-7 items-center justify-center rounded-sm transition-colors",
							!isDark && "bg-background shadow-sm"
						)}
						aria-hidden="true"
					>
						<Sun className="size-3.5 text-muted-foreground" />
					</span>
					<span
						className={cn(
							"flex size-7 items-center justify-center rounded-sm transition-colors",
							isDark && "bg-background shadow-sm"
						)}
						aria-hidden="true"
					>
						<Moon className="size-3.5 text-muted-foreground" />
					</span>
				</Button>
			</div>
		</header>
	);
}
