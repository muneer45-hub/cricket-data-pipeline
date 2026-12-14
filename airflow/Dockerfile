# Airflow image for the cricket pipeline.
#
# It starts from the official Airflow image and adds what our tasks need:
#   - Java, because PySpark runs on the Java Virtual Machine
#   - a separate Python virtual environment with the project's packages
#     (PySpark, dbt, pandas...), kept apart from Airflow's own packages
#     so that their dependencies never conflict

FROM apache/airflow:3.4.0

# --- HTTPS compatibility ------------------------------------------------------
# Use standard key-exchange settings for HTTPS (see airflow/openssl.cnf for
# the reason). ENV applies to the build steps below and to the running
# container, so pip, the API calls and the downloads all use it.
COPY airflow/openssl.cnf /etc/ssl/openssl-compat.cnf
ENV OPENSSL_CONF=/etc/ssl/openssl-compat.cnf

# --- System packages (need root) ---------------------------------------------
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/pipeline-venv \
    && chown airflow:0 /opt/pipeline-venv

# --- Project packages (as the normal airflow user) ---------------------------
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/pipeline-venv \
    && PIP_USER=false /opt/pipeline-venv/bin/python -m pip install --no-cache-dir --default-timeout=120 --retries 10 -r /tmp/requirements.txt

# --- PostgreSQL JDBC driver for Spark ----------------------------------------
# Spark needs this driver file to write to PostgreSQL. Downloading it here,
# once, means the pipeline does not have to fetch it every time it runs.
USER root
RUN mkdir -p /opt/spark-jars && chown airflow:0 /opt/spark-jars
USER airflow
RUN python -c "import urllib.request; urllib.request.urlretrieve('https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar', '/opt/spark-jars/postgresql.jar')"
ENV SPARK_JDBC_JAR=/opt/spark-jars/postgresql.jar
