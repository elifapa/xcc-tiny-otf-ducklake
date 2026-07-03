import sqlglot
from sqlglot import exp


def dump_tree(sql: str) -> None:
    print("=" * 70)
    print("SQL:", sql)
    root = sqlglot.parse_one(sql)

    # 1) Top-level type — this is what you dispatch on.
    print("ROOT type:", type(root).__name__)

    # 2) Full structural repr — shows every arg name and nesting.
    print("\n--- repr tree ---")
    print(repr(root))

    # 3) Walk every node with indentation = depth in the tree.
    print("\n--- walk (indented by depth) ---")
    for node in root.walk():
        indent = "  " * _depth(node)
        extras = []
        if node.args.get("kind"):
            k = node.args["kind"]
            extras.append(f"kind={k if isinstance(k, str) else k.sql()}")
        if getattr(node, "name", None):
            extras.append(f"name={node.name}")
        print(f"{indent}{type(node).__name__} "
              f"args={list(node.args.keys())} {' '.join(extras)}")


def _depth(node) -> int:
    d = 0
    p = node.parent
    while p is not None:
        d += 1
        p = p.parent
    return d


for sql in [
    "CREATE SCHEMA sales",
    "CREATE TABLE sales.orders (id INTEGER, name VARCHAR)",
    "INSERT INTO sales.orders (id, name) VALUES (1, 'a'), (2, 'b')",
    "SELECT * FROM sales.orders",
    "SELECT * FROM sales.orders FOR TIMESTAMP AS OF '2026-07-01 00:00:00'",
    "SELECT id, name FROM sales.orders WHERE id > 1 LIMIT 10",
    "SELECT id, name FROM sales.orders WHERE name = 'b' AND id > 1",
]:
    dump_tree(sql)