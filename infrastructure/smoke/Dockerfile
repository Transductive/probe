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
