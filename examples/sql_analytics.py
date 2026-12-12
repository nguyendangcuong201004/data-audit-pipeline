"""SQL analytics example against PostgreSQL.

Start PostgreSQL first:
    docker compose up -d db
Then:
    .venv312/bin/python -m examples.sql_analytics
"""
from __future__ import annotations

from src import db, sql_analytics
from src.serialization import dumps_json


def main() -> None:
    engine = db.get_engine()
    db.init_db(engine)
    sql_analytics.ensure_analytics_schema(engine)
    print("Query catalog:")
    for query in sql_analytics.query_catalog():
        print(f"- {query['name']}: {query['description']} ({', '.join(query['demonstrates'])})")
    print("\nResults:")
    for name, result in sql_analytics.run_all_queries(engine).items():
        print(f"\n## {name} ({result['row_count']} rows)")
        for row in result["rows"][:5]:
            print(dumps_json(row, indent=None))


if __name__ == "__main__":
    main()
