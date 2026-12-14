export type Metadata<MetadataType> = MetadataType extends never
  ? {
      metadata?: never;
    }
  : {
      metadata: MetadataType;
    };

export type ResourceMetadata = {
  assetId?: number;
  assetExternalId?: string;
  /** DMS space of the linked asset instance (required for correct instances.retrieve). */
  assetSpace?: string;
  timeseriesExternalId?: string;
  timeseriesSpace?: string;
  fileExternalId?: string;
  fileSpace?: string;
  text?: string;
  status?: string;
  page?: number; // Page number for multi-page documents
};

export type OrnateFileAnnotation<MetadataType = ResourceMetadata> = Metadata<MetadataType> & {
  id: string;
  width: number;
  height: number;
  x: number;
  y: number;
  resourceType: string;
  source?: "dms";
  onAnnotationClick?: (data: OrnateFileAnnotation) => void;
};
