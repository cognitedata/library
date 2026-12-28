import abc
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from typing import cast

from cognite.client import CogniteClient
from cognite.client.data_classes import RowWrite
from cognite.client.data_classes.annotation_types.primitives import BoundingBox
from cognite.client.data_classes.data_modeling import (
    DirectRelationReference,
    Edge,
    EdgeApply,
    InstancesApplyResult,
    Node,
    NodeApply,
    NodeId,
    NodeOrEdgeData,
    ViewId,
)
from cognite.client.data_classes.data_modeling.query import EdgeResultSetExpression, Query, Select
from cognite.client.data_classes.filters import And, Equals, HasData, In
from cognite.client.exceptions import CogniteAPIError
from fa_constants import FUNCTION_EXTERNAL_ID, QUERY_PAGE_SIZE
from services.config_service import Config
from services.logger_service import CogniteFunctionLogger
from utils.data_structures import DiagramAnnotationStatus
from utils.soft_delete_limit import is_soft_delete_limit


@dataclass(frozen=True)
class ProtectedBox:
    """Region of an annotation on the file that another user or application created."""

    page: int
    coords: tuple[float, float, float, float]
    edge_space: str
    edge_external_id: str
    source_created_user: str


class IApplyService(abc.ABC):
    """
    Interface for applying/deleting annotations to a node
    """

    @abc.abstractmethod
    def process_and_apply_annotations_for_file(
        self,
        file_node: Node,
        regular_item: dict[str, object] | None,
        pattern_item: dict[str, object] | None,
        clean_old: bool,
    ) -> tuple[str, str]:
        pass

    @abc.abstractmethod
    def update_instances(
        self,
        list_node_apply: list[NodeApply] | NodeApply | None = None,
        list_edge_apply: list[EdgeApply] | EdgeApply | None = None,
    ) -> InstancesApplyResult:
        pass


class GeneralApplyService(IApplyService):
    """
    Implementation of the ApplyService interface.
    """

    EXTERNAL_ID_LIMIT: int = 256
    FUNCTION_ID: str = FUNCTION_EXTERNAL_ID
    # Legacy finalize function ID — still present on annotations from older deployments.
    OWN_SOURCE_CREATED_USERS: tuple[str, ...] = (FUNCTION_ID, "fn_file_annotation_finalize")

    def __init__(self, client: CogniteClient, config: Config, logger: CogniteFunctionLogger):
        self.client: CogniteClient = client
        self.config: Config = config
        self.logger: CogniteFunctionLogger = logger
        self.raw_db: str = self.config.raw_tables.raw_db
        self.raw_pattern_table: str = self.config.raw_tables.raw_table_doc_pattern
        self.raw_doc_doc_table: str = self.config.raw_tables.raw_table_doc_doc
        self.raw_doc_tag_table: str = self.config.raw_tables.raw_table_doc_tag
        self.core_annotation_view_id: ViewId = config.data_model_views.core_annotation_view.as_view_id()
        self.file_view_id: ViewId = config.data_model_views.file_view.as_view_id()
        self.file_annotation_type = config.data_model_views.file_view.annotation_type
        apply_config = config.finalize_function.apply_service
        self.asset_approve_threshold = apply_config.asset_auto_approval_threshold
        self.asset_suggest_threshold = apply_config.asset_auto_suggest_threshold
        self.file_approve_threshold = apply_config.file_auto_approval_threshold
        self.file_suggest_threshold = apply_config.file_auto_suggest_threshold
        self.sink_node_ref = DirectRelationReference(
            space=config.finalize_function.apply_service.sink_node.space,
            external_id=config.finalize_function.apply_service.sink_node.external_id,
        )
        self._deletes_refused: bool = False

    def process_and_apply_annotations_for_file(
        self,
        file_node: Node,
        regular_item: dict[str, object] | None,
        pattern_item: dict[str, object] | None,
        clean_old: bool,
    ) -> tuple[str, str]:
        """
        Performs the complete annotation workflow for a single file.

        Processes diagram detection results (regular and pattern mode), removes old annotations if needed,
        creates annotation edges in the data model, writes annotation data to RAW tables,
        and updates the file node's tag status.

        When CDF refuses the clean because the project holds too many soft-deleted instances, the old
        annotations it did not delete are kept and the new ones are still applied.

        The function uses spatial deduplication to prevent creating duplicate annotations when the same
        region is detected by both regular and pattern modes. Only annotations from regular mode that
        meet confidence thresholds are tracked, ensuring pattern annotations aren't incorrectly filtered.

        Args:
            file_node: The file node instance to annotate.
            regular_item: Dictionary containing regular diagram detect results with 'annotations' key.
            pattern_item: Dictionary containing pattern mode diagram detect results with 'annotations' key.
            clean_old: Whether to delete existing annotations before applying new ones.

        Returns:
            A tuple containing:
                - Summary message of regular annotations applied
                - Summary message of pattern annotations created
        """
        file_id = file_node.as_id()
        file_properties = (file_node.properties or {}).get(self.file_view_id) or {}
        source_id = cast(str, file_properties.get("sourceId"))
        scope_columns = self._file_scope_raw_columns(file_properties)

        if clean_old:
            deleted_counts = self._delete_annotations_for_file(file_id)
            message = (
                f"\t- Deleted {deleted_counts['doc']} doc, "
                f"{deleted_counts['tag']} tag, and "
                f"{deleted_counts['pattern']} pattern annotations."
            )
            if deleted_counts["kept"]:
                message += f" Kept {deleted_counts['kept']} old annotations CDF did not delete."
            self.logger.info(message)

        has_regular = bool(regular_item and regular_item.get("annotations"))
        has_pattern = bool(pattern_item and pattern_item.get("annotations"))
        protected_boxes = self._list_protected_boxes(file_id) if has_regular or has_pattern else []

        # Step 1: Process regular annotations and collect their spatial locations
        # Mapping dict: key=(page, (x_min, y_min, x_max, y_max)), value=set of external_ids
        # Used to prevent duplicate annotations
        regular_edges, doc_rows, tag_rows = [], [], []
        processed_bounding_boxes: dict[tuple[int, tuple[float, float, float, float]], set[str]] = {}
        skipped_count = 0
        if regular_item and has_regular:
            for annotation in regular_item["annotations"]:
                edges, skipped = self._detect_annotation_to_edge_applies(
                    file_id,
                    source_id,
                    doc_rows,
                    tag_rows,
                    annotation,
                    processed_bounding_boxes,
                    scope_columns,
                    protected_boxes,
                )
                regular_edges.extend(edges)
                skipped_count += skipped

        # Step 2: Process pattern annotations, skipping those with spatial overlap
        pattern_edges, pattern_rows = [], []
        if pattern_item and has_pattern:
            pattern_edges, pattern_rows, removed_pattern_external_ids = self._process_pattern_results(
                pattern_item, file_node, processed_bounding_boxes, protected_boxes
            )
            if removed_pattern_external_ids:
                regular_edges = [e for e in regular_edges if e.external_id not in removed_pattern_external_ids]
                doc_rows[:] = [r for r in doc_rows if r.key not in removed_pattern_external_ids]
                tag_rows[:] = [r for r in tag_rows if r.key not in removed_pattern_external_ids]

        # Step 3: Apply all data model and RAW changes
        self.update_instances(list_edge_apply=regular_edges + pattern_edges)
        if doc_rows:
            self.client.raw.rows.insert(
                db_name=self.raw_db,
                table_name=self.raw_doc_doc_table,
                row=doc_rows,
                ensure_parent=True,
            )
        if tag_rows:
            self.client.raw.rows.insert(
                db_name=self.raw_db,
                table_name=self.raw_doc_tag_table,
                row=tag_rows,
                ensure_parent=True,
            )
        if pattern_rows:
            self.client.raw.rows.insert(
                db_name=self.raw_db,
                table_name=self.raw_pattern_table,
                row=pattern_rows,
                ensure_parent=True,
            )

        regular_summary = f"Applied {len(doc_rows)} doc and {len(tag_rows)} tag annotations."
        if skipped_count:
            regular_summary += f" Skipped {skipped_count} detections already annotated by another source."
        return (
            regular_summary,
            f"Created {len(pattern_rows)} new pattern detections.",
        )

    def update_instances(
        self,
        list_node_apply: list[NodeApply] | NodeApply | None = None,
        list_edge_apply: list[EdgeApply] | EdgeApply | None = None,
    ) -> InstancesApplyResult:
        """
        Applies node and/or edge updates to the data model.

        Args:
            list_node_apply: Optional NodeApply or list of NodeApply objects to update.
            list_edge_apply: Optional EdgeApply or list of EdgeApply objects to update.

        Returns:
            InstancesApplyResult containing the results of the apply operation.
        """
        return self.client.data_modeling.instances.apply(nodes=list_node_apply, edges=list_edge_apply, replace=False)

    def _delete_annotations_for_file(self, file_id: NodeId) -> dict[str, int]:
        """
        Removes existing annotations created by this function for a file from both data model and RAW tables.

        Deletes annotation edges (doc-to-doc, doc-to-tag, and pattern annotations) and their
        corresponding RAW table entries to prepare for fresh annotations. Edges CDF refuses to delete
        because of the soft-deleted instance limit are kept, together with their RAW rows.

        Args:
            file_id: NodeId of the file whose annotations should be deleted.

        Returns:
            Counts of deleted annotations and of old annotations kept:
            {"doc": int, "tag": int, "pattern": int, "kept": int}.
        """

        counts = {"doc": 0, "tag": 0, "pattern": 0, "kept": 0}
        std_edges = self._list_annotations_for_file(
            file_id, file_id.space
        )  # NOTE: Regular diagram detect annotations are stored in the file's instance space
        if std_edges:
            deleted = self._delete_edges(std_edges)
            doc_keys, tag_keys = [], []
            for edge in std_edges:
                if edge.external_id not in deleted:
                    counts["kept"] += 1
                elif edge.type.external_id == self.file_annotation_type:
                    doc_keys.append(edge.external_id)
                else:
                    tag_keys.append(edge.external_id)
            if doc_keys:
                self.client.raw.rows.delete(
                    db_name=self.raw_db,
                    table_name=self.raw_doc_doc_table,
                    key=doc_keys,
                )
            if tag_keys:
                self.client.raw.rows.delete(
                    db_name=self.raw_db,
                    table_name=self.raw_doc_tag_table,
                    key=tag_keys,
                )
            counts["doc"], counts["tag"] = len(doc_keys), len(tag_keys)

        pattern_edges = self._list_annotations_for_file(
            file_id, self.sink_node_ref.space
        )  # NOTE: Annotations produced from pattern mode are stored in the same instance space as the sink node
        if pattern_edges:
            deleted = self._delete_edges(pattern_edges)
            row_keys = [edge.external_id for edge in pattern_edges if edge.external_id in deleted]
            if row_keys:
                self.client.raw.rows.delete(
                    db_name=self.raw_db,
                    table_name=self.raw_pattern_table,
                    key=row_keys,
                )
            counts["pattern"] = len(row_keys)
            counts["kept"] += len(pattern_edges) - len(row_keys)
        return counts

    def _delete_edges(self, edges: list[Edge]) -> set[str]:
        """
        Deletes annotation edges of one instance space.

        Once CDF refuses a delete because of the soft-deleted instance limit, deletes are skipped for the rest
        of the function call: the limit only clears as soft-deleted instances are purged after their grace period.

        Args:
            edges: Edges to delete, all in the same instance space.

        Returns:
            External ids of the edges CDF deleted.

        Raises:
            CogniteAPIError: Any other delete error, or the limit error with results CDF did not report.
        """
        if self._deletes_refused:
            return set()
        try:
            self.client.data_modeling.instances.delete(edges=[edge.as_id() for edge in edges])
        except CogniteAPIError as e:
            # Unknown results may already be deleted; keeping their RAW rows could leave them out of step.
            if not is_soft_delete_limit(e) or e.unknown:
                raise
            self._deletes_refused = True
            self.logger.warning(
                "CDF refused annotation deletes: the project has reached its limit of soft-deleted instances. "
                "Old annotations are kept and new ones are applied on top; deletes are skipped for the rest of "
                "this function call. Soft-deleted instances are purged after a grace period (3 days by default); ask "
                "Cognite Support to raise the limit if this persists.",
                section="BOTH",
            )
            # The SDK reports deleted instances by external id only; all edges share one space.
            return {item for item in e.successful if isinstance(item, str)}
        return {edge.external_id for edge in edges}

    def _list_annotations_for_file(self, node_id: NodeId, edge_instance_space: str) -> list[Edge]:
        """
        Retrieves the annotation edges this function (or its legacy finalize predecessor) created for a
        specific file in a given instance space.

        Manual and third-party annotations are excluded so they survive a clean.

        Args:
            node_id: NodeId of the file to query annotations for.
            edge_instance_space: Instance space where the annotation edges are stored.

        Returns:
            The annotation edges connected to the file node and created by this function, read a page at a
            time and without properties: deleting them only needs their ids and types.
        """
        own_edges_filter = And(
            Equals(["edge", "space"], edge_instance_space),
            Equals(
                ["edge", "startNode"],
                {"space": node_id.space, "externalId": node_id.external_id},
            ),
            HasData(views=[self.core_annotation_view_id]),
            In(
                self.core_annotation_view_id.as_property_ref("sourceCreatedUser"),
                list(self.OWN_SOURCE_CREATED_USERS),
            ),
        )

        edges: list[Edge] = []
        cursor: str | None = None
        while True:
            query = Query(
                with_={"edges": EdgeResultSetExpression(filter=own_edges_filter, limit=QUERY_PAGE_SIZE)},
                select={"edges": Select()},
                cursors={"edges": cursor},
            )
            result = self.client.data_modeling.instances.query(query)
            page = list(result["edges"])
            edges.extend(page)
            cursor = result.cursors.get("edges")
            if not cursor or len(page) < QUERY_PAGE_SIZE:
                return edges

    def _list_protected_boxes(self, file_id: NodeId) -> list[ProtectedBox]:
        """
        Reads the regions of annotations on a file that this function did not create.

        Manual mappings and annotations from other applications can live in any instance space, so the
        edges are listed by start node only.

        Args:
            file_id: NodeId of the file being annotated.

        Returns:
            One ProtectedBox per such edge that has a page and a box with an area.
        """
        edges = self.client.data_modeling.instances.list(
            instance_type="edge",
            sources=[self.core_annotation_view_id],
            filter=And(
                Equals(["edge", "startNode"], {"space": file_id.space, "externalId": file_id.external_id}),
                HasData(views=[self.core_annotation_view_id]),
            ),
            limit=-1,
        )

        boxes: list[ProtectedBox] = []
        for edge in edges:
            properties = (edge.properties or {}).get(self.core_annotation_view_id) or {}
            source_created_user = properties.get("sourceCreatedUser")
            if source_created_user in self.OWN_SOURCE_CREATED_USERS:
                continue
            page = properties.get("startNodePageNumber")
            values = [properties.get(f"startNode{axis}") for axis in ("XMin", "YMin", "XMax", "YMax")]
            if not isinstance(page, int) or not all(isinstance(value, (int, float)) for value in values):
                continue
            x_min, y_min, x_max, y_max = (float(cast(float, value)) for value in values)
            if x_max <= x_min or y_max <= y_min:
                continue
            boxes.append(
                ProtectedBox(
                    page=page,
                    coords=(x_min, y_min, x_max, y_max),
                    edge_space=edge.space,
                    edge_external_id=edge.external_id,
                    source_created_user=str(source_created_user),
                )
            )
        return boxes

    def _find_protected_box(
        self, protected_boxes: list[ProtectedBox], page: int | None, bounding_box: BoundingBox
    ) -> ProtectedBox | None:
        """The protected box on the same page that equals, contains, or lies inside the given box."""
        coords = self._bounding_box_to_coords(bounding_box)
        for box in protected_boxes:
            if box.page != page:
                continue
            if self._bounding_box_contains(box.coords, coords) or self._bounding_box_contains(coords, box.coords):
                return box
        return None

    def _process_pattern_results(
        self,
        result_item: dict[str, object],
        file_node: Node,
        existing_bounding_boxes: dict[tuple[int, tuple[float, float, float, float]], set[str]],
        protected_boxes: list[ProtectedBox],
    ) -> tuple[list[EdgeApply], list[RowWrite], set[str]]:
        """
        Processes pattern mode detection results into annotation edges and RAW rows.

        Creates pattern-based annotations that link to a sink node rather than specific entities,
        allowing review and approval of pattern-detected annotations before linking to actual entities.
        Uses spatial deduplication to skip patterns already covered by regular detection results that
        met confidence thresholds, and patterns on top of manual or third-party annotations.

        Args:
            result_item: Dictionary containing pattern mode detection results with 'annotations' key.
            file_node: The file node being annotated.
            existing_bounding_boxes: Mapping of (page, (x_min, y_min, x_max, y_max)) to sets of
                external IDs from regular annotations that met confidence thresholds.
                Used to avoid duplicate annotations.
            protected_boxes: Regions of annotations this function did not create. A pattern that equals,
                contains, or lies inside one of them is skipped.

        Returns:
            A tuple containing:
                - List of EdgeApply objects for pattern annotations
                - List of RowWrite objects for RAW table entries
        """
        file_id = file_node.as_id()
        file_properties = (file_node.properties or {}).get(self.file_view_id) or {}
        source_id = cast(str, file_properties.get("sourceId"))
        scope_columns = self._file_scope_raw_columns(file_properties)
        doc_patterns, edge_applies = [], []
        removed_external_ids: set[str] = set()

        for detect_annotation in result_item.get("annotations", []):
            region = detect_annotation.get("region") or {}
            bounding_box: BoundingBox = self._extract_bounding_box_from_region(region)
            page = region.get("page")

            if self._find_protected_box(protected_boxes, page, bounding_box) is not None:
                continue

            if self._is_bounding_box_covered(existing_bounding_boxes, page, bounding_box):
                continue

            entities = detect_annotation.get("entities", [])
            if not entities:
                continue

            coords = self._bounding_box_to_coords(bounding_box)

            for existing_page, existing_coords in list(existing_bounding_boxes.keys()):
                if existing_page != page:
                    continue

                if self._bounding_box_contains(coords, existing_coords):
                    removed_external_ids.update(existing_bounding_boxes.pop((existing_page, existing_coords), set()))

            file_entity = next((e for e in entities if e.get("annotation_type") == "diagrams.FileLink"), None)
            asset_entity = next((e for e in entities if e.get("annotation_type") == "diagrams.AssetLink"), None)

            matches = []

            if file_entity:
                matches.append(file_entity)
            if asset_entity and asset_entity is not file_entity:
                matches.append(asset_entity)

            if not matches:
                matches.append(entities[0])

            for entity in matches:
                external_id = self._create_pattern_annotation_id(
                    file_id, detect_annotation, bounding_box, entity.get("annotation_type")
                )
                annotation_type = entity.get(
                    "annotation_type",
                    self.config.data_model_views.target_entities_view.annotation_type,
                )
                annotation_properties = self._create_annotation_properties_from_detection(
                    file_id=file_id,
                    detect_annotation=detect_annotation,
                    status=DiagramAnnotationStatus.SUGGESTED.value,
                )
                annotation_properties["tags"] = []
                edge_apply = EdgeApply(
                    space=self.sink_node_ref.space,
                    external_id=external_id,
                    type=DirectRelationReference(
                        space=self.core_annotation_view_id.space,
                        external_id=annotation_type,
                    ),
                    start_node=DirectRelationReference(space=file_id.space, external_id=file_id.external_id),
                    end_node=self.sink_node_ref,
                    sources=[
                        NodeOrEdgeData(
                            source=self.core_annotation_view_id,
                            properties=annotation_properties,
                        )
                    ],
                )
                edge_applies.append(edge_apply)
                row_columns = {
                    "externalId": external_id,
                    "startSourceId": source_id,
                    "startNode": file_id.external_id,
                    "startNodeSpace": file_id.space,
                    "endNode": self.sink_node_ref.external_id,
                    "endNodeSpace": self.sink_node_ref.space,
                    "endNodeResourceType": entity.get("resource_type", "Unknown"),
                    "viewId": self.core_annotation_view_id.external_id,
                    "viewSpace": self.core_annotation_view_id.space,
                    "viewVersion": self.core_annotation_view_id.version,
                    **annotation_properties,
                    **scope_columns,
                }
                doc_patterns.append(RowWrite(key=external_id, columns=row_columns))
        return edge_applies, doc_patterns, removed_external_ids

    def _file_scope_raw_columns(self, file_properties: object) -> dict[str, str]:
        """Values of the configured scope properties on the annotated file, for RAW rows.

        Keys match the extraction pipeline names (`primaryScopeProperty`, `secondaryScopeProperty`).
        A property that is not configured is omitted.
        """
        properties = file_properties if isinstance(file_properties, dict) else {}
        columns: dict[str, str] = {}
        primary_name = (self.config.parameters.primary_scope_property or "").strip()
        secondary_name = (self.config.parameters.secondary_scope_property or "").strip()
        if primary_name:
            value = properties.get(primary_name)
            columns["primaryScopeProperty"] = value.strip() if isinstance(value, str) else ""
        if secondary_name:
            value = properties.get(secondary_name)
            columns["secondaryScopeProperty"] = value.strip() if isinstance(value, str) else ""
        return columns

    def _detect_annotation_to_edge_applies(
        self,
        file_instance_id: NodeId,
        source_id: str,
        doc_doc: list[RowWrite],
        doc_tag: list[RowWrite],
        detect_annotation: dict[str, object],
        processed_bounding_boxes: dict[tuple[int, tuple[float, float, float, float]], set[str]],
        scope_columns: dict[str, str],
        protected_boxes: list[ProtectedBox],
    ) -> tuple[list[EdgeApply], bool]:
        """
        Converts a single detection annotation into edge applies and RAW row writes.

        Creates annotation edges linking the file to detected entities, applying confidence thresholds
        to determine approval/suggestion status. Also creates corresponding RAW table entries.
        Only annotations meeting confidence thresholds are added to the
        processed_bounding_boxes dict for spatial deduplication with pattern mode results.
        A detection on top of a manual or third-party annotation writes nothing, but its region is
        still recorded so pattern mode treats it as taken.

        Args:
            file_instance_id: NodeId of the file being annotated.
            source_id: Source ID of the file for RAW table logging.
            doc_doc: List to append doc-to-doc annotation RAW rows to (modified in place).
            doc_tag: List to append doc-to-tag annotation RAW rows to (modified in place).
            detect_annotation: Dictionary containing a single detection result with
                'region', 'entities', 'confidence', and 'text' keys.
            processed_bounding_boxes: Mapping of (page, (x_min, y_min, x_max, y_max)) to
                sets of external IDs for regular annotations (modified in place).
            scope_columns: File primary/secondary scope values to store on each RAW row.
            protected_boxes: Regions of annotations this function did not create.

        Returns:
            A tuple containing:
                - EdgeApply objects for each entity in the detection that meets confidence thresholds
                - Whether the detection was skipped because a protected box already covers it
        """
        edges = []
        # NOTE: File annotation endpoint returns multiple of the same entities when matched on different aliases
        edge_external_id: list[str] = []
        region = detect_annotation.get("region") or {}
        bounding_box: BoundingBox = self._extract_bounding_box_from_region(region)
        page = region.get("page")
        protected_box = self._find_protected_box(protected_boxes, page, bounding_box)
        skipped = False
        for entity in detect_annotation.get("entities", []):
            # NOTE: Remove self references
            if file_instance_id.as_tuple() == (entity.get("space"), entity.get("external_id")):
                continue
            status = self._status_for_confidence(
                cast(str | None, entity.get("annotation_type")),
                cast(float, detect_annotation.get("confidence", 0.0)),
            )
            if status is None:
                continue

            external_id = self._create_annotation_id(file_instance_id, entity, detect_annotation, bounding_box)

            self._add_processed_bounding_box(processed_bounding_boxes, page, bounding_box, external_id)

            if protected_box is not None:
                skipped = True
                continue

            # skip when duplicate is present
            if external_id in edge_external_id:
                continue
            edge_external_id.append(external_id)

            annotation_properties = self._create_annotation_properties_from_detection(
                file_id=file_instance_id,
                detect_annotation=detect_annotation,
                status=status,
                bounding_box=bounding_box,
            )
            edge = EdgeApply(
                space=file_instance_id.space,
                external_id=external_id,
                type=DirectRelationReference(
                    space=self.core_annotation_view_id.space,
                    external_id=entity.get("annotation_type"),
                ),
                start_node=DirectRelationReference(
                    space=file_instance_id.space,
                    external_id=file_instance_id.external_id,
                ),
                end_node=DirectRelationReference(space=entity.get("space"), external_id=entity.get("external_id")),
                sources=[
                    NodeOrEdgeData(
                        source=self.core_annotation_view_id,
                        properties=annotation_properties,
                    )
                ],
            )
            edges.append(edge)

            doc_log = {
                "externalId": external_id,
                "startSourceId": source_id,
                "startNode": file_instance_id.external_id,
                "startNodeSpace": file_instance_id.space,
                "endNode": entity.get("external_id"),
                "endNodeSpace": entity.get("space"),
                "endNodeResourceType": entity.get("resource_type"),
                "viewId": self.core_annotation_view_id.external_id,
                "viewSpace": self.core_annotation_view_id.space,
                "viewVersion": self.core_annotation_view_id.version,
                **annotation_properties,
                **scope_columns,
            }
            if entity.get("annotation_type") == self.file_annotation_type:
                doc_doc.append(RowWrite(key=external_id, columns=doc_log))
            else:
                doc_tag.append(RowWrite(key=external_id, columns=doc_log))

        if skipped and protected_box is not None:
            self.logger.info(
                f"\t- Already annotated: '{detect_annotation.get('text')}' on page {page} of "
                f"{file_instance_id.external_id} is covered by edge "
                f"({protected_box.edge_space}, {protected_box.edge_external_id}) "
                f"created by {protected_box.source_created_user}. Not recreated."
            )
        return edges, skipped

    def _status_for_confidence(self, annotation_type: str | None, confidence: float) -> str | None:
        """
        Classifies a regular detection by the thresholds of its link type.

        Args:
            annotation_type: ``diagrams.FileLink`` or ``diagrams.AssetLink``.
            confidence: Confidence reported by diagram detect.

        Returns:
            The annotation status, or None when the confidence is below the suggest threshold.
        """
        if annotation_type == self.file_annotation_type:
            approve, suggest = self.file_approve_threshold, self.file_suggest_threshold
        else:
            approve, suggest = self.asset_approve_threshold, self.asset_suggest_threshold
        if confidence >= approve:
            return DiagramAnnotationStatus.APPROVED.value
        if confidence >= suggest:
            return DiagramAnnotationStatus.SUGGESTED.value
        return None

    def _create_stable_hash(self, raw_annotation: dict[str, object], bounding_box: BoundingBox) -> str:
        """
        Generates a stable hash for an annotation to enable unique identification.

        Creates a deterministic hash based on annotation text, page, and bounding box coordinates.
        This hash is used as part of the annotation external ID to ensure stable, reproducible
        annotation identifiers across re-runs.

        Args:
            raw_annotation: Dictionary containing annotation detection data with 'text' and 'region' keys.
            bounding_box: BoundingBox object containing the spatial coordinates of the annotation.

        Returns:
            10-character hash string representing the annotation.
        """
        text = raw_annotation.get("text", "")
        region = raw_annotation.get("region", {})
        stable_representation = {
            "text": text,
            "page": region.get("page"),
            "bounding_box": bounding_box.dump_yaml(),
        }
        return sha256(json.dumps(stable_representation, sort_keys=True).encode()).hexdigest()[:10]

    def _create_annotation_id(
        self, file_id: NodeId, entity: dict[str, object], raw_annotation: dict[str, object], bounding_box: BoundingBox
    ) -> str:
        """
        Creates a unique external ID for a regular annotation edge.

        Combines file ID, entity ID, detected text, and a stable hash to create a
        human-readable yet unique identifier, truncating if necessary to stay within
        CDF's 256 character limit.

        Args:
            file_id: NodeId of the file being annotated.
            entity: Dictionary containing the detected entity information with 'external_id' key.
            raw_annotation: Dictionary containing annotation detection data with 'text' and 'region' keys.
            bounding_box: BoundingBox object used for generating the stable hash component.

        Returns:
            Unique external ID string for the annotation edge (max 256 characters).
        """
        hash_ = self._create_stable_hash(raw_annotation, bounding_box)
        text = raw_annotation.get("text", "")
        naive = f"{file_id.external_id}:{entity.get('external_id')}:{text}:{hash_}"
        if len(naive) < self.EXTERNAL_ID_LIMIT:
            return naive
        prefix = f"{file_id.external_id}:{entity.get('external_id')}:{text}"
        if len(prefix) > self.EXTERNAL_ID_LIMIT - 11:
            prefix = prefix[: self.EXTERNAL_ID_LIMIT - 11]
        return f"{prefix}:{hash_}"

    def _create_pattern_annotation_id(
        self,
        file_id: NodeId,
        raw_annotation: dict[str, object],
        bounding_box: BoundingBox,
        entity_type: str | None = None,
    ) -> str:
        """
        Creates a unique external ID for a pattern annotation edge.

        Similar to regular annotations but prefixed with "pattern:" to distinguish pattern-detected
        annotations that link to sink nodes rather than specific entities.

        Args:
            file_id: NodeId of the file being annotated.
            raw_annotation: Dictionary containing annotation detection data with 'text' and 'region' keys.
            bounding_box: BoundingBox object used for generating the stable hash component.

        Returns:
            Unique external ID string for the pattern annotation edge (max 256 characters).
        """
        hash_ = self._create_stable_hash(raw_annotation, bounding_box)
        text = raw_annotation.get("text", "")
        prefix = f"pattern:{file_id.external_id}:{text}"
        if entity_type:
            short_type = entity_type.split(".")[-1].lower() if isinstance(entity_type, str) else str(entity_type)
            prefix = f"{prefix}:{short_type}"
        if len(prefix) > self.EXTERNAL_ID_LIMIT - 11:
            prefix = prefix[: self.EXTERNAL_ID_LIMIT - 11]
        return f"{prefix}:{hash_}"

    def _extract_bounding_box_from_region(self, region: dict[str, object]) -> BoundingBox:
        """
        Extracts and creates a BoundingBox from a diagram detection region.

        Converts the vertices array from the diagram detect API response into a proper
        BoundingBox object by computing the min/max coordinates from all vertices.

        Args:
            region: Dictionary containing 'vertices' list with 'x' and 'y' coordinates.

        Returns:
            BoundingBox object with computed x_min, x_max, y_min, y_max boundaries.
        """
        vertices = region.get("vertices", [])
        if not vertices or not isinstance(vertices, list):
            return BoundingBox(x_min=0.0, x_max=0.0, y_min=0.0, y_max=0.0)
        x_coords = [v.get("x") for v in vertices if isinstance(v, dict) and v.get("x") is not None]
        y_coords = [v.get("y") for v in vertices if isinstance(v, dict) and v.get("y") is not None]
        if not x_coords or not y_coords:
            return BoundingBox(x_min=0.0, x_max=0.0, y_min=0.0, y_max=0.0)
        return BoundingBox(x_min=min(x_coords), x_max=max(x_coords), y_min=min(y_coords), y_max=max(y_coords))

    def _bounding_box_to_coords(self, bounding_box: BoundingBox) -> tuple[float, float, float, float]:
        return (bounding_box.x_min, bounding_box.y_min, bounding_box.x_max, bounding_box.y_max)

    def _bounding_box_contains(
        self, outer: tuple[float, float, float, float], inner: tuple[float, float, float, float]
    ) -> bool:
        return outer[0] <= inner[0] and outer[1] <= inner[1] and outer[2] >= inner[2] and outer[3] >= inner[3]

    def _add_processed_bounding_box(
        self,
        processed_bounding_boxes: dict[tuple[int, tuple[float, float, float, float]], set[str]],
        page: int,
        bounding_box: BoundingBox,
        external_id: str,
    ) -> None:
        """
        Record an annotation external_id for a given page/coords key.

        Args:
            processed_bounding_boxes: Mapping of (page, (x_min, y_min, x_max, y_max)) to
                sets of external_ids. Each external_id identifies an annotation edge.
                Used for spatial deduplication and to remove regular annotations when
                pattern results supersede them.
            page: Page number where the bounding box is located.
            bounding_box: BoundingBox object for the detection region.
            external_id: The external id of the created annotation edge to record.
        """
        coords = self._bounding_box_to_coords(bounding_box)
        existing_external_ids = processed_bounding_boxes.get((page, coords))

        if existing_external_ids is not None:
            existing_external_ids.add(external_id)
        else:
            processed_bounding_boxes[(page, coords)] = {external_id}

        return None

    def _is_bounding_box_covered(
        self,
        processed_bounding_boxes: dict[tuple[int, tuple[float, float, float, float]], set[str]],
        page: int,
        bounding_box: BoundingBox,
    ) -> bool:
        coords = self._bounding_box_to_coords(bounding_box)

        for existing_page, existing_coords in processed_bounding_boxes:
            if existing_page != page:
                continue

            if existing_coords == coords or self._bounding_box_contains(existing_coords, coords):
                return True

        return False

    def _create_annotation_properties_from_detection(
        self,
        file_id: NodeId,
        detect_annotation: dict[str, object],
        status: str,
        bounding_box: BoundingBox | None = None,
    ) -> dict[str, object]:
        """
        Creates annotation properties dictionary from a detection result.

        Extracts common annotation properties including confidence, status, text, page number,
        and bounding box coordinates for use in EdgeApply objects or RAW table entries.

        Args:
            file_id: NodeId of the file being annotated.
            detect_annotation: Dictionary containing detection result data with 'confidence', 'text',
                             and 'region' keys.
            status: Annotation status string (e.g., 'Approved', 'Suggested').
            bounding_box: Optional pre-computed BoundingBox object. If None, will be extracted from
                         the detection region.

        Returns:
            Dictionary of annotation properties ready for EdgeApply or RAW table insertion,
            including standard fields and bounding box coordinates.
        """
        region = detect_annotation.get("region") or {}
        if bounding_box is None:
            bounding_box = self._extract_bounding_box_from_region(region)

        now = datetime.now(UTC).replace(microsecond=0)
        properties = {
            "name": file_id.external_id,
            "confidence": detect_annotation.get("confidence", 0.0),
            "status": status,
            "startNodePageNumber": region.get("page"),
            "startNodeText": detect_annotation.get("text"),
            "sourceCreatedUser": self.FUNCTION_ID,
            "sourceUpdatedUser": self.FUNCTION_ID,
            "sourceCreatedTime": now.isoformat(),
            "sourceUpdatedTime": now.isoformat(),
        }

        # Add bounding box coordinates if available
        if bounding_box:
            properties.update(
                {
                    "startNodeXMin": bounding_box.x_min,
                    "startNodeYMin": bounding_box.y_min,
                    "startNodeXMax": bounding_box.x_max,
                    "startNodeYMax": bounding_box.y_max,
                }
            )

        return properties
