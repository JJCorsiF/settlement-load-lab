# Contributing

Install Java 21 and use the Maven Wrapper from the project directory.

Run `./mvnw verify` on Linux or macOS and `mvnw.cmd verify` in Windows Command Prompt. The build checks formatting, runs the unit tests and SpotBugs with FindSecBugs, and writes the JaCoCo report to `target/site/jacoco/`. Run `./mvnw spotless:apply` to format the source and review the resulting changes. Run `./mvnw -Psonar sonar:sonar` when you have a configured Sonar server.

Before submitting a change, start Kafka and PostgreSQL and run the [integration tests](README.md#verify-and-stop). Automated checks cover Linux, macOS and Windows, with real-service integration and Compose smoke checks on Linux.

## Prepare a release

Choose a stable [Semantic Version](https://semver.org/) in `MAJOR.MINOR.PATCH` format. The release build uses that version for the executable and container image, runs the integration and smoke checks, and produces the verified packages and their SHA-256 checksums. The default project version is defined in [the Maven build file](pom.xml).
