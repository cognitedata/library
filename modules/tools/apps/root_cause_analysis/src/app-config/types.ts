import type { ConfigNode } from "./schema";

export type { PromptKey } from "./schema";

/** Parsed config sections. Node metadata (`schemaVersion`, `name`, `description`) is dropped. */
export type AppConfig = Omit<
	ConfigNode,
	"schemaVersion" | "name" | "description"
>;

export type ViewKey = keyof AppConfig["dataModel"]["views"];

/** Views the shipped node omits; the app skips them when absent. */
export type OptionalViewKey = "incident" | "limsSamplePoint" | "limsResult";

export type RequiredViewKey = Exclude<ViewKey, OptionalViewKey>;

export type ViewReferenceConfig = AppConfig["dataModel"]["views"]["asset"];

export type ViewMapping = NonNullable<AppConfig["viewMappings"]["asset"]>;
