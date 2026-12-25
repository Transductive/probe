# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183
FROM python:3.13-slim@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f AS client
WORKDIR /smoke
RUN pip install --no-cache-dir pyarrow==22.0.0 websocket-client==1.9.0
COPY smoke.py .
ENTRYPOINT ["python", "-u", "smoke.py"]

FROM maven:3.9-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS seed
WORKDIR /fixture
COPY pom.xml .
COPY Seed.java src/main/java/
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --quiet compile dependency:copy-dependencies -DincludeScope=runtime
ENTRYPOINT ["java", "-cp", "target/classes:target/dependency/*", "Seed"]
