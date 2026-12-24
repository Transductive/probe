# syntax=docker/dockerfile:1
FROM python:3.13-slim AS client
WORKDIR /smoke
RUN pip install --no-cache-dir pyarrow==22.0.0 websocket-client==1.9.0
COPY smoke.py .
ENTRYPOINT ["python", "-u", "smoke.py"]

FROM maven:3.9-eclipse-temurin-17 AS seed
WORKDIR /fixture
COPY pom.xml .
COPY Seed.java src/main/java/
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --quiet compile dependency:copy-dependencies -DincludeScope=runtime
ENTRYPOINT ["java", "-cp", "target/classes:target/dependency/*", "Seed"]
