# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a AS client
WORKDIR /smoke
RUN pip install --no-cache-dir --only-binary=pyarrow pyarrow==26.0.1 websocket-client==1.9.0
COPY smoke.py .
ENTRYPOINT ["python", "-u", "smoke.py"]

FROM maven:3.10.2-eclipse-temurin-27@sha256:f290c21ed5f807f94c4d9cb4bfd7d73fa2be3b3905ee508130352935eea0e23f AS seed
WORKDIR /fixture
COPY pom.xml .
COPY Seed.java src/main/java/
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --quiet compile dependency:copy-dependencies -DincludeScope=runtime
ENTRYPOINT ["java", "-cp", "target/classes:target/dependency/*", "Seed"]

# Spark is an independent metadata-table oracle against the same REST catalog.
FROM seed AS spark-dependencies
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --quiet dependency:copy \
    -Dartifact=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 -DoutputDirectory=/spark-jars && \
    cp target/dependency/iceberg-aws-bundle-1.12.0.jar /spark-jars/

FROM apache/spark:4.1.4-python3@sha256:847f91f8bb2f28d632064dfe632d423020f8fd60b27c7704c0e5bf5b0c6432c7 AS spark
COPY --from=spark-dependencies /spark-jars/ /opt/spark/jars/
COPY spark_metadata.py /opt/spark/work-dir/
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/opt/spark/work-dir/spark_metadata.py"]
