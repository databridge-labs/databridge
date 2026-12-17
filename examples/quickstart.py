"""Create a small, synthetic SQLite-to-CSV quickstart without overwriting files."""

import sqlite3
from contextlib import closing
from pathlib import Path

root = Path("quickstart-demo")
root.mkdir()  # Refuse to overwrite an earlier demo.
with closing(sqlite3.connect(root / "customers.db")) as connection:
    connection.execute("CREATE TABLE customers (id INTEGER, name TEXT)")
    connection.executemany(
        "INSERT INTO customers VALUES (?, ?)", [(1, "Alice"), (2, "Bob")]
    )
    connection.commit()

(root / "pipeline.yaml").write_text(
    """version: 1
pipeline:
  name: customers
source:
  type: sqlite
  path: quickstart-demo/customers.db
  query: SELECT id, name FROM customers ORDER BY id
destination:
  type: csv
  path: quickstart-demo/customers.csv
  mode: error
execution:
  batch_size: 50000
transformations:
  rename:
    id: customer_id
quality:
  required_columns: [customer_id, name]
""",
    encoding="utf-8",
)
print("Created quickstart-demo/pipeline.yaml")
