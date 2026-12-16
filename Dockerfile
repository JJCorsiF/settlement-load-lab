FROM eclipse-temurin:21.0.13_9-jdk-noble@sha256:114cabb73033ca4ce7ceec3deb62396bc1b716282bae051ed3c1d82e38fcab2d AS build
WORKDIR /workspace
# The checksum is for the ZIP archive; prevent wrapper tar.gz fallback.
RUN if ! command -v unzip; then echo "Installing missing unzip for pinned ZIP checksum verification"; apt-get update && apt-get install --no-install-recommends -y unzip && rm -rf /var/lib/apt/lists/*; fi
COPY .mvn .mvn
COPY mvnw pom.xml spotbugs-exclude.xml ./
RUN ./mvnw --batch-mode dependency:go-offline
COPY src src
COPY build/HealthCheck.java /tmp/HealthCheck.java
ARG RELEASE_VERSION
RUN ./mvnw --batch-mode ${RELEASE_VERSION:+-Drevision="$RELEASE_VERSION"} verify && javac -d /tmp/healthcheck /tmp/HealthCheck.java

FROM eclipse-temurin:21.0.13_9-jre-noble@sha256:0eda5830ed7b669abc246a8dc520ea8a23cab06f9a8d4b6964109e2f2394e46f
WORKDIR /app
COPY --from=build /workspace/target/settlement-load-lab.jar app.jar
COPY --from=build /tmp/healthcheck healthcheck
USER 10001:10001
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=12 CMD ["java", "-cp", "/app/healthcheck", "HealthCheck"]
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
