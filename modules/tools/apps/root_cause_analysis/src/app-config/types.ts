import type { ConfigNode } from "./schema";

/** Parsed config sections. Node metadata (`schemaVersion`, `name`, `description`) is dropped. */
export type AppConfig = Omit<
	ConfigNode,
	"schemaVersion" | "name" | "description"
>;

export type ViewKey = keyof AppConfig["dataModel"]["views"];

export type RequiredViewKey = ViewKey;

export type ViewReferenceConfig = AppConfig["dataModel"]["views"]["asset"];

export type ViewMapping = NonNullable<AppConfig["viewMappings"]["asset"]>;
