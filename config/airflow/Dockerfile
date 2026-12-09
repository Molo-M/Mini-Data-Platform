FROM apache/airflow:3.4.0-python3.12

# Install the extra Python packages. Repeating "apache-airflow==<version>"
# stops pip from upgrading or downgrading Airflow while it installs them.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
