FROM apache/airflow:3.1.8-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir --timeout 120 --retries 10 pyspark==3.5.8 pytest

# jars pour lire/écrire en s3a:// (même version que le hadoop de pyspark)
RUN cd $(python -c "import pyspark; print(pyspark.__path__[0])")/jars \
    && curl -fsSLO --retry 5 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSLO --retry 5 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

COPY dags /opt/airflow/dags
COPY jobs /opt/airflow/jobs
COPY data /opt/airflow/data
COPY tests /opt/airflow/tests
COPY pyproject.toml /opt/airflow/
