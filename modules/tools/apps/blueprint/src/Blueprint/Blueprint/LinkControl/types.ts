export type Link = {
  url: string;
  name: string;
};

/** Shape-linked Cognite resource for “Open in Fusion” (priority: asset → time series → file). */
export type CdfResource =
  | {
      type: "asset";
      externalId: string;
      /** DMS instance **space** for the asset node (Fusion explorer path segment). */
      space?: string;
    }
  | {
      type: "timeSeries";
      externalId: string;
      /** DMS instance **space** for the timeseries node (Fusion search path segment). */
      space?: string;
    }
  | { type: "file"; externalId: string; space?: string };
