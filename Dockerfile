# syntax=docker/dockerfile:1
# The JAR is the same for every platform.
FROM --platform=$BUILDPLATFORM eclipse-temurin:25-jdk AS build
WORKDIR /build
COPY gradlew *.gradle.kts gradle.properties ./
COPY gradle gradle
COPY src src
ARG VERSION=0.0.1-SNAPSHOT
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon bootJar -Pversion=$VERSION
RUN java -Djarmode=tools -jar build/libs/olly.jar extract --layers --destination extracted

FROM eclipse-temurin:25-jre
RUN apt-get update && apt-get install --yes --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 --create-home --home-dir /olly olly
USER olly
WORKDIR /olly
COPY --from=build /build/extracted/dependencies/ ./
COPY --from=build /build/extracted/spring-boot-loader/ ./
COPY --from=build /build/extracted/snapshot-dependencies/ ./
COPY --from=build /build/extracted/application/ ./
# The standalone database.
RUN mkdir data
VOLUME /olly/data
EXPOSE 8080
# Java needs about 300 MB besides its heap, so a larger share gets a 1 GB container killed.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError"
# Many nodes starting on a small computer take over a minute.
HEALTHCHECK --start-period=3m --start-interval=1s --interval=10s --timeout=5s \
  CMD curl --fail --silent --output /dev/null "http://localhost:${MANAGEMENT_SERVER_PORT:-${SERVER_PORT:-8080}}/actuator/health/readiness"
ENTRYPOINT ["java", "-jar", "olly.jar"]
