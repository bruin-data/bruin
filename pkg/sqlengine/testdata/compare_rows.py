# /// script
# requires-python = "==3.12.*"
# dependencies = ["chdb==4.5.1", "duckdb==2.0.1", "pgserver==0.1.4", "psycopg2-binary==2.9.13"]
# ///
"""Execute the fixed SQL pairs from TestTranspileRows in local engines."""

import json
import os
import sqlite3
import sys

os.environ["TZ"] = "UTC"

import chdb
import duckdb
import pgserver
import psycopg2

server = pgserver.get_server(sys.argv[1])
pg = psycopg2.connect(server.get_uri())
pg.autocommit = True
sqlite = sqlite3.connect(":memory:")


def rows(engine, sql):
    if engine == "clickhouse":
        result = chdb.query(
            sql + " SETTINGS output_format_json_quote_64bit_integers=0", "JSONCompact"
        )
        return [tuple(row) for row in json.loads(str(result))["data"]]
    if engine == "duckdb":
        return duckdb.sql(sql).fetchall()
    if engine == "sqlite":
        return sqlite.execute(sql).fetchall()
    if engine == "postgres":
        with pg.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall()
    raise ValueError(engine)


failures = 0
for line in sys.stdin:
    source, target, original, generated = json.loads(line)
    try:
        expected = rows(source, original)
        actual = rows(target, generated)
        if expected == actual:
            continue
        print(f"{expected!r} != {actual!r}")
    except (duckdb.Error, psycopg2.Error, sqlite3.Error, RuntimeError) as error:
        print(error)
    print(f"{source}: {original}\n{target}: {generated}")
    failures += 1
sys.exit(bool(failures))
