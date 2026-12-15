# Dependency and license inventory

The table covers the executable JAR built with the project’s Maven configuration. Versions come from the resolved Maven runtime graph and the packaged `BOOT-INF/lib` entries. License names are based on upstream Maven POM declarations, including inherited metadata.

| Packaged component | Version | Declared license |
| --- | --- | --- |
| Spring Boot modules, launcher and JAR-mode tools | 4.0.9, with Actuator at 4.0.10 | Apache-2.0 |
| Spring Framework modules | 7.0.11 | Apache-2.0 |
| Spring Kafka | 4.0.9 | Apache-2.0 |
| Kafka clients | 4.4.0 | Apache-2.0 |
| HikariCP | 7.0.2 | Apache-2.0 |
| PostgreSQL JDBC | 42.7.15 | BSD-2-Clause |
| Jackson core, databind and annotations | 3.2.4 core and databind, 2.22 annotations | Apache-2.0 |
| Embedded Tomcat core, EL and WebSocket | 11.0.29 | Apache-2.0 |
| Jakarta Annotations API | 3.0.0 | EPL-2.0 or GPL-2.0 with Classpath Exception |
| Micrometer core, commons, observation and Jakarta integration | 1.16.8 | Apache-2.0 |
| HdrHistogram | 2.2.2 | CC0-1.0 or BSD-2-Clause |
| LatencyUtils | 2.0.3 | CC0-1.0 |
| Logback classic and core | 1.6.6 | EPL-2.0 or LGPL-2.1-only |
| Log4j API and SLF4J bridge | 2.25.5 | Apache-2.0 |
| SLF4J API and JUL bridge | 2.0.20 | MIT |
| Commons Logging | 1.3.6 | Apache-2.0 |
| SnakeYAML | 2.5 | Apache-2.0 |
| JSpecify | 1.0.1 | Apache-2.0 |
| Checker Framework qualifiers | 3.55.1 | MIT |
| zstd-jni | 1.5.7-14 | BSD-2-Clause |
| lz4-java | 1.11.4 | Apache-2.0 |
| snappy-java | 1.1.10.10 | Apache-2.0 |

To refresh the inventory, resolve the Maven runtime graph and inspect the assembled JAR. The Maven listing includes starter coordinates. Packaging omits the starter JARs and adds Spring Boot's JAR-mode tools.

```sh
./mvnw verify
./mvnw dependency:list -DincludeScope=runtime -DoutputFile=target/runtime-dependencies.txt
jar tf target/settlement-load-lab-0.1.0-SNAPSHOT.jar
```

The demo also uses pin-by-digest images for Apache Kafka 4.1.2 and PostgreSQL 17.11 in [compose.yaml](../compose.yaml), and Eclipse Temurin 21 JDK and JRE images in the [Dockerfile](../Dockerfile). The primary upstream licenses are Apache-2.0 for Kafka, the PostgreSQL License for PostgreSQL, and GPL-2.0 with the Classpath Exception for OpenJDK. Image packages and bundled native code have their own notices. This inventory summarizes the primary components and Maven artifacts. For redistribution, consult the notices in the exact artifacts and images. The vendored Maven Wrapper license and notice are in [third-party/maven-wrapper](../third-party/maven-wrapper).
