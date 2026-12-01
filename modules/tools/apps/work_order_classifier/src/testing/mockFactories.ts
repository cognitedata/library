/**
 * Typed stand-ins for tests.
 * Remaining vi.mock calls stub third-party UI (Aura, Radix, framer-motion),
 * asset URLs, or replace a hook with a fixture. App services are injected
 * through ServiceProvider / ConfigStateProvider instead of module mocks.
 */
import type { CogniteClient } from "@cognite/sdk";
import type { LucideIcon, LucideProps } from "lucide-react";
import { createElement, forwardRef } from "react";

/**
 * Partial Cognite client for unit tests.
 * The declared return type is a full client so service functions accept the double.
 * The value is the partial the test supplied.
 */
export function mockClient<T extends object>(partial: T): CogniteClient & T;
export function mockClient<T extends object>(partial: T): T {
	return partial;
}

/** Anchor element used when tests stub document.createElement("a"). */
export function mockAnchor(click: () => void): HTMLAnchorElement {
	const anchor = document.createElementNS(
		"http://www.w3.org/1999/xhtml",
		"a"
	) as HTMLAnchorElement;
	anchor.click = click;
	return anchor;
}

/**
 * Icon component stand-in for LucideIcon props.
 * Call sites pass className; the forwardRef shape matches LucideIcon.
 */
export function mockIcon(testId = "FakeIcon"): LucideIcon {
	const Icon = forwardRef<SVGSVGElement, Omit<LucideProps, "ref">>(
		function Icon({ className }, ref) {
			return createElement("svg", { "data-testid": testId, className, ref });
		}
	);
	Icon.displayName = testId;
	return Icon;
}
