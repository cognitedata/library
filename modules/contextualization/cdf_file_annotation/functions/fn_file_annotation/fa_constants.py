"""Fixed behavior and resource names for file annotation."""

from typing import Final

# Written as sourceCreatedUser on the instances and RAW rows this function creates; cleanup matches on it.
FUNCTION_EXTERNAL_ID: Final = "fn_file_annotation"
BATCH_SIZE: Final = 50
PAGE_RANGE: Final = 50
MAX_RETRY_ATTEMPTS: Final = 3
MAX_ENTITY_SEARCH_LIMIT: Final = 2  # Promote needs one match, or a second to tell the text is ambiguous
PREPARE_FILE_LIMIT: Final = 10000
LAUNCH_STATE_LIMIT: Final = 1000
QUERY_PAGE_SIZE: Final = 1000
PROMOTE_CANDIDATE_LIMIT: Final = 500
PROMOTE_RAW_FETCH_WORKERS: Final = 8  # RAW has no multi-key retrieve; rows of a batch are read in parallel
FUNCTION_TIME_BUDGET_MINUTES: Final = 7
DEBUG_RESPONSE_PREVIEW_CHARS: Final = 20000  # DEBUG logs show at most this much of a detect job response
# The SDK already retried these; a stage waits and tries once more on the next loop iteration.
TRANSIENT_HTTP_CODES: Final = frozenset({408, 429, 500, 502, 503, 504})
LOCAL_RATE_LIMIT_SLEEP_SECONDS: Final = 900
# A stage retries a run whose query timed out this many times in a row, waiting 15s, 30s, 60s, then fails.
QUERY_TIMEOUT_MAX_RETRIES: Final = 3
QUERY_TIMEOUT_BACKOFF_SECONDS: Final = 15

# Match entities are read through the DMS sync endpoint on top of a cached copy in a CDF file.
ENTITY_SYNC_CACHE_VERSION: Final = 2  # bump when what a read selects changes, to start new caches
ENTITY_SYNC_QUERY_NAME: Final = "entities"
ENTITY_SYNC_STATE_KEY_PREFIX: Final = "entity_sync_state_"
ENTITY_SYNC_CACHE_FILE_PREFIX: Final = "fa_entity_cache_"
ENTITY_SYNC_BATCH_SIZE: Final = 1000
ENTITY_SYNC_MIN_BATCH_SIZE: Final = 100
ENTITY_SYNC_BATCH_SIZE_FACTOR: Final = 0.8
ENTITY_SYNC_MAX_RETRIES: Final = 4
ENTITY_SYNC_RETRY_BACKOFF_SECONDS: Final = 2
ENTITY_SYNC_CHECKPOINT_SECONDS: Final = 300  # a long read is stored this often, so a crash loses little
# Auto pattern samples of a scope are stored in the RAW entity cache table and reused while their inputs match.
PATTERN_SAMPLES_KEY_PREFIX: Final = "pattern_samples:"
PATTERN_SAMPLES_VERSION: Final = 1  # bump when the sample generation changes, so stored samples are regenerated

# Diagram detect config - see DiagramDetectConfig in the Cognite SDK docs. None = use API default.
MIN_TOKENS: Final = 2
PARTIAL_MATCH: Final = True
ANNOTATION_EXTRACT: Final[bool | None] = None  # cannot be True together with READ_EMBEDDED_TEXT
CASE_SENSITIVE: Final[bool | None] = None
NO_TEXT_INBETWEEN: Final = True
NATURAL_READING_ORDER: Final = True
FUZZINESS_FUZZY_SCORE: Final[float | None] = 1
FUZZINESS_MAX_BOXES: Final[int | None] = None
FUZZINESS_MIN_CHARS: Final = 4
DIRECTION_DELTA: Final[float | None] = None
DIRECTION_WEIGHTS: Final[dict[str, float] | None] = {
    "left": 1.0,
    "right": 1.0,
    "up": 1.0,
    "down": 1.0,
}
MIN_FUZZY_SCORE: Final = 0.81
READ_EMBEDDED_TEXT: Final = True
REMOVE_LEADING_ZEROS: Final[bool | None] = False
# Dictionary of strings to substitute, copy default list if you want to modify/add/remove
# or replace with your custom substitutions.
SUBSTITUTIONS: Final[dict[str, list[str]] | None] = None  #  {"0": ["O", "Q"], "I": ["1", "l"]}

CORE_ANNOTATION_SCHEMA_SPACE: Final = "cdf_cdm"
CORE_ANNOTATION_EXTERNAL_ID: Final = "CogniteDiagramAnnotation"
CORE_ANNOTATION_VERSION: Final = "v1"
FILE_ANNOTATION_TYPE: Final = "diagrams.FileLink"
TARGET_ANNOTATION_TYPE: Final = "diagrams.AssetLink"

# Must match the module's raw/ resources, the access group's RAW scope, the extraction pipeline
# rawTables list, the transformations, and the Annotation Quality dashboard.
RAW_DB: Final = "raw_file_annotation"
RAW_TABLE_CACHE: Final = "annotation_entities_cache"
RAW_TABLE_DOC_TAG: Final = "annotation_documents_tags"
RAW_TABLE_DOC_DOC: Final = "annotation_documents_docs"
RAW_TABLE_DOC_PATTERN: Final = "annotation_documents_patterns"
RAW_TABLE_PROMOTE_CACHE: Final = "annotation_tags_cache"
RAW_TABLE_MANUAL_PATTERNS: Final = "manual_patterns_catalog"
RAW_TABLE_ANNOTATION_STATUS_REPORT: Final = "annotation_file_status_report"

TAG_ANNOTATED: Final = "Annotated"
TAG_ANNOTATION_FAILED: Final = "AnnotationFailed"
TAG_ANNOTATION_IN_PROCESS: Final = "AnnotationInProcess"
TAG_DETECT_IN_DIAGRAMS: Final = "DetectInDiagrams"
TAG_PROMOTE_ATTEMPTED: Final = "PromoteAttempted"
TAG_SCOPE_WIDE_DETECT: Final = "ScopeWideDetect"
TAG_TO_ANNOTATE: Final = "ToAnnotate"
EXCLUDED_PREPARE_TAGS: Final = [TAG_ANNOTATION_IN_PROCESS, TAG_ANNOTATED, TAG_ANNOTATION_FAILED]
LAUNCH_STATUSES: Final = ["New", "Retry"]
PROCESSING_STATUS: Final = "Processing"
SUGGESTED_STATUS: Final = "Suggested"

PROMOTE_FILE_ENTITIES: Final = True
PROMOTE_TARGET_ENTITIES: Final = True
DELETE_REJECTED_EDGES: Final = True
DELETE_SUGGESTED_EDGES: Final = False
SOFT_DELETE_LIMIT_MARKER: Final = "maximum number of soft deleted instances"
PROMOTE_CLEANUP_BATCH_SIZE: Final = 1000

DEFAULT_NORMALIZATION_SUBSTITUTIONS: Final = [
    (r"(?<!\d)0+(\d+)", r"\1"),
    (r"[^A-Za-z0-9]", ""),
]
