import os

import psycopg
from psycopg.rows import dict_row

from agentvisor_sdk.schema import create_tables

if __name__ == "__main__":
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row) as conn:
        create_tables(conn)
    print("the tables are up to date")
