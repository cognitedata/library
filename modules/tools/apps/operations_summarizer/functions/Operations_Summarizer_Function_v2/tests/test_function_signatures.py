"""Function helpers keep a small explicit parameter surface."""

import ast
from pathlib import Path


def test_non_entrypoint_functions_have_at_most_three_parameters() -> None:
    # Arrange
    function_dir = Path(__file__).resolve().parents[1]
    violations: list[str] = []
    # Act
    for path in sorted(function_dir.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if node.name in {"handle", "handle_podcast"}:
                continue
            arguments = node.args.posonlyargs + node.args.args + node.args.kwonlyargs
            count = len(arguments) + int(node.args.vararg is not None) + int(node.args.kwarg is not None)
            if arguments and arguments[0].arg in {"self", "cls"}:
                count -= 1
            if count > 3:
                violations.append(f"{path.name}:{node.lineno} {node.name}({count})")

    # Assert
    assert not violations, f"Functions with more than three parameters: {', '.join(violations)}"
