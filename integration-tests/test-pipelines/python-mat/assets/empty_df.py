""" @bruin
name: mat.empty_df
materialization:
    type: table
    strategy: merge
columns:
    - name: day
      type: date
      primary_key: true
    - name: total
      type: integer
connection: duckdb-python-mat
@bruin """

import pandas as pd


def materialize():
    return pd.DataFrame()
