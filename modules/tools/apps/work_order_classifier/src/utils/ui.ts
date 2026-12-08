import { type ClassValue, clsx } from "clsx";
import { twMerge } from "tailwind-merge";

// Style scope configuration for portal containers
const styleScope = {
	styleScope: "eos-style-scope",
	portalContainer: "eos-portal-container",
};

let portalContainer: HTMLElement | null = null;

/**
 * Utility function to merge Tailwind CSS classes.
 * Combines clsx for conditional classes and tailwind-merge for deduplication.
 */
export function cn(...inputs: ClassValue[]): string {
	return twMerge(clsx(inputs));
}

/**
 * Converts a slug string to PascalCase.
 * @example "my-component" -> "MyComponent"
 */
export function slugToPascalCase(slug: string): string {
	return slug
		.split("-")
		.map((part) => part.charAt(0).toUpperCase() + part.slice(1))
		.join("");
}

/**
 * Gets or creates the portal container for Radix UI components.
 * Container is created in document.body to avoid positioning issues
 * from the shell app's container query context.
 * The result is cached to avoid side effects on subsequent calls during React renders.
 */
export const getPortalContainer = (): HTMLElement | undefined => {
	if (portalContainer) {
		return portalContainer;
	}

	if (typeof window === "undefined") {
		return undefined;
	}

	let container = document?.getElementById(styleScope.portalContainer);

	if (!container) {
		container = document.createElement("div");
		container.id = styleScope.portalContainer;
		container.className = styleScope.styleScope;
		container.style.position = "fixed";
		container.style.zIndex = "1000";
		document.body.appendChild(container);
	}

	portalContainer = container;
	return container;
};
