#!/bin/bash
# Start script for the Airflow container.
#
# 1. Make sure the database that Airflow uses for its own records exists.
# 2. Tell Airflow how to connect to that database.
# 3. Start Airflow.

set -e

# --- 1. Create the metadata database if it is missing -------------------------
# Airflow keeps its own data (DAG runs, task states, logs index) in a
# database called "airflow", separate from the "cricket" data.
python - <<'PYTHON'
import os
import psycopg2

connection = psycopg2.connect(
    host=os.environ["DB_HOST"],
    port=os.environ["DB_PORT"],
    dbname=os.environ["DB_NAME"],
    user=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
)
connection.autocommit = True   # CREATE DATABASE cannot run inside a transaction
cursor = connection.cursor()
cursor.execute("SELECT 1 FROM pg_database WHERE datname = 'airflow'")
if cursor.fetchone() is None:
    cursor.execute("CREATE DATABASE airflow")
    print("Created the 'airflow' metadata database")
else:
    print("The 'airflow' metadata database already exists")
connection.close()
PYTHON

# --- 2. Build the connection address for Airflow ------------------------------
# Airflow wants the database settings as one address (URL):
#     postgresql+psycopg2://user:password@host:port/airflow
# A password can contain characters such as "@" or ":" that have a special
# meaning inside a URL, so the user name and password are URL-encoded first
# (for example "@" becomes "%40").
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$(python - <<'PYTHON'
import os
from urllib.parse import quote_plus

user = quote_plus(os.environ["DB_USER"])
password = quote_plus(os.environ["DB_PASSWORD"])
host = os.environ["DB_HOST"]
port = os.environ["DB_PORT"]
print(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/airflow")
PYTHON
)"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN

# --- 3. Start Airflow ---------------------------------------------------------
# "standalone" runs every Airflow component in this one container:
# the scheduler, the DAG processor, the API server and the web UI.
# It is the simple setup meant for a single machine.
exec airflow standalone
