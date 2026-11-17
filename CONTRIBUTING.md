# Contributing

Install Java 21, Git, and Gitleaks 8.24.3 or a compatible later release. Use Git Bash for hooks on Windows. Enable the versioned hooks from the checkout root.

```sh
git config --local core.hooksPath .githooks
```

Run `./mvnw verify` on Linux or macOS and `mvnw.cmd verify` in Windows Command Prompt. The build checks formatting, runs the unit tests and SpotBugs with FindSecBugs, and writes the JaCoCo report to `target/site/jacoco/`. Run `./mvnw spotless:apply` when you want to format files, review the resulting diff, then stage the intended changes. Run Sonar explicitly with `./mvnw -Psonar sonar:sonar` against a configured server.

Pre-commit scans the staged changes with Gitleaks and compiles and analyzes an isolated copy of the index. Commit messages use [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/). Before pushing a review branch, start Kafka and PostgreSQL with `docker compose --project-name settlement-load-lab up -d --wait kafka postgres`. Pre-push checks each outgoing commit tip with Gitleaks and `./mvnw -Dlab.integration=true verify`. The protected branches are `main`, `master`, `dev`, and `development`. Use a pull request for integration. CI checks the proposed integration on Linux, macOS and Windows and runs the real-service and Compose checks on Linux.

For a one-off local bypass, pass `-c core.hooksPath=/dev/null` to Git from a POSIX shell or Git Bash. CI and branch protection still apply.
