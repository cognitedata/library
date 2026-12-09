"""Function logs are emitted through a single structured stdout helper."""

import ast
from pathlib import Path


def test_print_is_confined_to_cli_and_logging_helper() -> None:
    # Arrange
    function_dir = Path(__file__).resolve().parents[1]
    violations: list[str] = []
    # Act
    for path in sorted(function_dir.glob("*.py")):
        if path.name in {"logging_utils.py", "run_local.py"}:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "print":
                violations.append(f"{path.name}:{node.lineno}")

    # Assert
    assert not violations, f"Direct print calls: {', '.join(violations)}"
