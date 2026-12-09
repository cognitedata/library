import { type QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
	type RenderHookOptions,
	type RenderHookResult,
	type RenderOptions,
	type RenderResult,
	render,
	renderHook,
} from "@testing-library/react";
import type { Context, ReactElement, ReactNode } from "react";
import { createTestQueryClient } from "./createTestQueryClient";

export interface RenderWithDepsOptions extends Omit<RenderOptions, "wrapper"> {
	queryClient?: QueryClient;
}

export interface RenderHookWithDepsOptions<TProps>
	extends Omit<RenderHookOptions<TProps>, "wrapper"> {
	queryClient?: QueryClient;
}

/** Renders a component wrapped in a DI context provider and a test QueryClientProvider. */
export function renderWithDeps<TDeps>(
	DepsContext: Context<TDeps>,
	deps: TDeps,
	ui: ReactElement,
	options: RenderWithDepsOptions = {}
): RenderResult {
	const { queryClient = createTestQueryClient(), ...renderOptions } = options;

	function Wrapper({ children }: { children: ReactNode }) {
		return (
			<QueryClientProvider client={queryClient}>
				<DepsContext.Provider value={deps}>{children}</DepsContext.Provider>
			</QueryClientProvider>
		);
	}

	return render(ui, { wrapper: Wrapper, ...renderOptions });
}

/** Renders a hook wrapped in a DI context provider and a test QueryClientProvider. */
export function renderHookWithDeps<TDeps, TResult, TProps = undefined>(
	DepsContext: Context<TDeps>,
	deps: TDeps,
	renderCallback: (initialProps: TProps) => TResult,
	options: RenderHookWithDepsOptions<TProps> = {}
): RenderHookResult<TResult, TProps> {
	const { queryClient = createTestQueryClient(), ...hookOptions } = options;

	function Wrapper({ children }: { children: ReactNode }) {
		return (
			<QueryClientProvider client={queryClient}>
				<DepsContext.Provider value={deps}>{children}</DepsContext.Provider>
			</QueryClientProvider>
		);
	}

	return renderHook(renderCallback, { wrapper: Wrapper, ...hookOptions });
}
