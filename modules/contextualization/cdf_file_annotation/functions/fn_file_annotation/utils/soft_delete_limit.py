"""Detects CDF refusing deletes because the project holds too many soft-deleted instances."""

from cognite.client.exceptions import CogniteAPIError
from fa_constants import SOFT_DELETE_LIMIT_MARKER


def is_soft_delete_limit(error: CogniteAPIError) -> bool:
    """True when CDF refused a delete because the project holds too many soft-deleted instances."""
    return error.code == 400 and SOFT_DELETE_LIMIT_MARKER in str(error.message)
