import ast
import math

MAX_FORMULA_LENGTH = 512
MAX_DATASET_SIZE = 10_000

_SAFE_BUILTINS: dict = {
    'abs': abs, 'all': all, 'any': any,
    'bool': bool, 'dict': dict, 'enumerate': enumerate,
    'filter': filter, 'float': float, 'int': int,
    'len': len, 'list': list, 'map': map,
    'max': max, 'min': min, 'range': range,
    'round': round, 'sorted': sorted, 'str': str,
    'sum': sum, 'tuple': tuple, 'zip': zip,
    'True': True, 'False': False, 'None': None,
}

_ALLOWED_NODE_TYPES: frozenset = frozenset({
    ast.Expression,
    ast.Constant, ast.Name, ast.Attribute, ast.Subscript, ast.Slice,
    ast.List, ast.Tuple, ast.Dict, ast.Set,
    ast.BinOp, ast.UnaryOp, ast.BoolOp, ast.Compare, ast.IfExp,
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.BitAnd, ast.BitOr, ast.BitXor,
    ast.UAdd, ast.USub, ast.Not, ast.Invert,
    ast.And, ast.Or,
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
    ast.Is, ast.IsNot, ast.In, ast.NotIn,
    ast.Call, ast.keyword,
    ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp, ast.comprehension,
    ast.Load, ast.Store, ast.Del,
})

# ast.Index was removed in Python 3.9; add it when present for 3.8 compat
if hasattr(ast, 'Index'):
    _ALLOWED_NODE_TYPES = _ALLOWED_NODE_TYPES | frozenset({ast.Index})  # type: ignore[attr-defined]


class _SafetyError(ValueError):
    pass


class _SafetyVisitor(ast.NodeVisitor):
    def visit(self, node: ast.AST) -> None:
        if type(node) not in _ALLOWED_NODE_TYPES:
            raise _SafetyError(f'Disallowed construct: {type(node).__name__}')
        self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if node.attr.startswith('_'):
            raise _SafetyError(f'Access to attribute "{node.attr}" is not allowed')
        self.generic_visit(node)

    def visit_Name(self, node: ast.Name) -> None:
        if node.id.startswith('_'):
            raise _SafetyError(f'Access to name "{node.id}" is not allowed')
        self.generic_visit(node)


def evaluate_formula(formula: str, records: list[dict]) -> float:
    """Evaluate a safe arithmetic/aggregation expression against a list of records.

    Only a strict allowlist of AST node types and built-in functions is permitted.
    The dataset is exposed as the ``records`` variable; no other ambient state is
    accessible.  Raises ``ValueError`` on any validation or runtime failure.
    """
    if not formula or not formula.strip():
        raise ValueError('Formula must not be empty')
    if len(formula) > MAX_FORMULA_LENGTH:
        raise ValueError(f'Formula exceeds the {MAX_FORMULA_LENGTH}-character limit')
    if len(records) > MAX_DATASET_SIZE:
        raise ValueError(f'Dataset exceeds the {MAX_DATASET_SIZE}-record limit')

    try:
        tree = ast.parse(formula.strip(), mode='eval')
    except SyntaxError:
        raise ValueError('Invalid formula syntax')

    try:
        _SafetyVisitor().visit(tree)
    except _SafetyError as exc:
        raise ValueError(str(exc))

    namespace = {**_SAFE_BUILTINS, 'records': records}

    try:
        result = eval(compile(tree, '<formula>', 'eval'), {'__builtins__': {}}, namespace)
    except ZeroDivisionError:
        raise ValueError('Formula caused division by zero')
    except (TypeError, KeyError, IndexError) as exc:
        raise ValueError(f'Formula runtime error: {type(exc).__name__}')
    except Exception:
        raise ValueError('Formula could not be evaluated')

    if not isinstance(result, (int, float)):
        raise ValueError(f'Formula must return a numeric value, got {type(result).__name__}')
    if not math.isfinite(result):
        raise ValueError('Formula returned a non-finite value')

    return float(result)
