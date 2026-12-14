#!/bin/bash
# Helper to run dbt with the database settings from .env
#
# Usage (from the project root):
#   bash run_dbt.sh debug     # check the connection
#   bash run_dbt.sh build     # build all models and run all tests
#   bash run_dbt.sh test      # run only the tests
#
# dbt does not read .env files by itself, so this script loads the
# variables first and then starts dbt inside the dbt_cricket folder.

set -e                      # stop if any command fails

set -a                      # export every variable that gets defined...
source .env                 # ...while reading the .env file
set +a

cd dbt_cricket
dbt "$@"                    # pass all arguments on to dbt
