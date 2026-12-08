/// <reference types="vite/client" />

declare module "js-yaml" {
	export function load(text: string): unknown;
	export function dump(
		obj: unknown,
		options?: { lineWidth?: number; noRefs?: boolean }
	): string;
}

interface ImportMetaEnv {
	readonly PROJECT: string;
	readonly BASE_URL: string;
	readonly CLIENT_ID: string;
	readonly CLIENT_SECRET: string;
	readonly DEV_MODE?: string;
}

interface ImportMeta {
	readonly env: ImportMetaEnv;
}
