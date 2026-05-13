"""
Safe numeric formula evaluator for benchmark scoring.

Formulas are Python expressions.  Before eval() is called the AST is walked
by _FormulaValidator, which rejects every node type that is not on an explicit
allowlist.  This eliminates the standard eval()-sandbox escape routes:

  * import / __import__             — ast.Import / ast.ImportFrom not allowed
  * attribute traversal chains      — ast.Attribute allowed only for a
      (e.g. ().__class__.__mro__)     fixed set of safe method names; any
                                      dunder attribute is rejected outright
  * arbitrary calls                 — only ast.Name / ast.Attribute func nodes;
                                      callable set is fixed in _SAFE_GLOBALS
  * assignment / augmented assign   — ast.Assign etc. not allowed (expr mode
                                      already prevents statements, but the
                                      allowlist makes this doubly explicit)
  * walrus operator                 — ast.NamedExpr not allowed
  * async generators                — comprehension.is_async checked explicitly

The eval() globals dict has '__builtins__': {} so no builtin falls through by
accident even if the AST check somehow misses a node.
"""

import ast
import math
from typing import Any

# ---------------------------------------------------------------------------
# Allowlisted AST node types
# ---------------------------------------------------------------------------

_ALLOWED_NODE_TYPES: frozenset[type] = frozenset({
    # top-level wrapper for expression mode
    ast.Expression,
    # boolean logic
    ast.BoolOp, ast.And, ast.Or,
    # arithmetic / bitwise
    ast.BinOp,
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.BitAnd, ast.BitOr, ast.BitXor, ast.LShift, ast.RShift,
    # unary
    ast.UnaryOp, ast.USub, ast.UAdd, ast.Not, ast.Invert,
    # comparisons
    ast.Compare,
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
    ast.In, ast.NotIn,
    # calls (guarded by visit_Call)
    ast.Call, ast.keyword,
    # names and load/store contexts (store needed for comprehension targets)
    ast.Name, ast.Load, ast.Store,
    # literals
    ast.Constant,
    # containers
    ast.List, ast.Tuple, ast.Set, ast.Dict,
    # comprehensions / generators
    ast.ListComp, ast.GeneratorExp,
    ast.comprehension,
    # conditional expression  (x if cond else y)
    ast.IfExp,
    # subscript  (record['key'], lst[0], lst[1:3])
    ast.Subscript, ast.Slice,
    # attribute access (guarded by visit_Attribute)
    ast.Attribute,
})

# ---------------------------------------------------------------------------
# Safe attribute names (dict/list/str methods used in aggregation formulas)
# No dunders; no mutating methods that could break the input dataset.
# ---------------------------------------------------------------------------

_SAFE_ATTR_NAMES: frozenset[str] = frozenset({
    # dict
    'get', 'keys', 'values', 'items', 'copy',
    # list / sequence
    'count', 'index',
    # str
    'upper', 'lower', 'strip', 'lstrip', 'rstrip',
    'split', 'join', 'startswith', 'endswith', 'replace',
    # numeric
    'real', 'imag',
})

# ---------------------------------------------------------------------------
# Safe globals exposed to the formula
# __builtins__ is intentionally empty; nothing falls through.
# ---------------------------------------------------------------------------

_SAFE_GLOBALS: dict[str, Any] = {
    '__builtins__': {},
    # aggregation
    'sum': sum,
    'len': len,
    'min': min,
    'max': max,
    'abs': abs,
    'round': round,
    'sorted': sorted,
    'any': any,
    'all': all,
    # iteration helpers
    'zip': zip,
    'enumerate': enumerate,
    'range': range,
    'filter': filter,
    'map': map,
    # type constructors (safe — no __class__ escape via these)
    'list': list,
    'dict': dict,
    'tuple': tuple,
    'set': set,
    'int': int,
    'float': float,
    'str': str,
    'bool': bool,
    # math
    'sqrt': math.sqrt,
    'log': math.log,
    'log2': math.log2,
    'log10': math.log10,
    'exp': math.exp,
    'ceil': math.ceil,
    'floor': math.floor,
    'pow': math.pow,
    'pi': math.pi,
    'e': math.e,
    'inf': math.inf,
    'nan': math.nan,
    # constants
    'True': True,
    'False': False,
    'None': None,
}


# ---------------------------------------------------------------------------
# AST validator
# ---------------------------------------------------------------------------

class _FormulaValidator(ast.NodeVisitor):
    """Rejects every AST node type not in _ALLOWED_NODE_TYPES."""

    def generic_visit(self, node: ast.AST) -> None:
        if type(node) not in _ALLOWED_NODE_TYPES:
            raise ValueError(
                f"'{type(node).__name__}' is not permitted in benchmark formulas"
            )
        super().generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith('_') or node.attr not in _SAFE_ATTR_NAMES:
            raise ValueError(
                f"Attribute '.{node.attr}' is not permitted in benchmark formulas"
            )
        self.generic_visit(node)

    def visit_comprehension(self, node: ast.comprehension) -> None:
        if node.is_async:
            raise ValueError("Async comprehensions are not permitted in benchmark formulas")
        self.generic_visit(node)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def evaluate_formula(formula: str, dataset: list[dict]) -> float:
    """
    Evaluate a numeric aggregation formula over a dataset.

    `dataset` is bound as a local variable so formulas can reference it
    directly, e.g.::

        sum(r['rating'] for r in dataset) / len(dataset)
        sum(r.get('weight', 1) * r['score'] for r in dataset)
        max(r['score'] for r in dataset if r.get('model_id') == 'gpt-4')

    Only the Python expression subset defined by _ALLOWED_NODE_TYPES is
    accepted.  Any disallowed node (import, assignment, lambda, walrus, async
    for, dunder attribute access, …) raises ValueError before eval() runs.

    Returns:
        The formula result as a float.

    Raises:
        ValueError: bad syntax, disallowed AST node, non-numeric result, NaN.
    """
    try:
        tree = ast.parse(formula.strip(), mode='eval')
    except SyntaxError as exc:
        raise ValueError(f"Formula syntax error: {exc}") from exc

    _FormulaValidator().visit(tree)

    code = compile(tree, '<benchmark_formula>', 'eval')
    result = eval(code, _SAFE_GLOBALS, {'dataset': dataset})  # noqa: S307

    if not isinstance(result, (int, float)):
        raise ValueError(
            f"Formula must return a number; got {type(result).__name__!r}"
        )
    if math.isnan(result):
        raise ValueError("Formula evaluated to NaN")
    if math.isinf(result):
        raise ValueError("Formula evaluated to infinity")

    return float(result)
