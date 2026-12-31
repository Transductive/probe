# Contributing to Probe

Probe is an early public alpha maintained by Transductive. Reproducible bugs, real-world Iceberg catalog feedback, and focused pull requests are welcome.

## Getting Started

Use the [local development guide](README.md#run-locally) to start Probe. File reproducible issues using the [bug report form](https://github.com/Transductive/probe/issues/new/choose).

## Pull Requests

1. Fork the repository and create a focused branch from `main`.
2. Run the relevant checks with `mise run test` and `mise run lint`. The README describes the disposable integration fixtures and documentation build.
3. Submit a pull request with the change, tests, and relevant screenshots or sanitized reproduction details.
4. Resolve review threads and keep the branch current with `main`. Squash merging requires passing CI and approval from [@MarquisC](https://github.com/MarquisC), the code owner.

Documentation-only PRs and pushes keep version, Compose, workflow and secret checks.
The project site is checked separately. Code changes, tags and manual runs
use the full build, dependency audits and integration suite.

Every change to `main` goes through a pull request. Only @MarquisC can override review or CI requirements on a PR. Direct pushes, force-pushes and deletion of `main` are blocked for everyone.

Open dependency updates manually. When upgrading Arrow, DataFusion or Iceberg, check that the versions work together and run the integration tests.

AI-assisted contributions are welcome. Contributors remain responsible for understanding their changes, testing them, and communicating relevant limitations. Keep real credentials, workplace SQL, and customer data out of public issues, tests, and pull requests.

Contributions are licensed under [Apache-2.0](LICENSE).

## Releasing Probe

1. Merge a PR that sets the same version in `Cargo.toml`, `web/package.json` and `web/public/docs/openapi.json`. Update the lockfile and README examples as needed.
2. Push one new tag named `v<version>` at the intended commit on `main`. For example, version `0.1.0-rc.1` uses `v0.1.0-rc.1`. Leave publication to [Probe CI](.github/workflows/ci.yaml). Creating a release in the GitHub UI would bypass the checks.
3. Watch the **tag run**. Rust tests, dependency and workflow checks, and release integration tests must all pass. CI verifies the tag still resolves to the tested commit on `main`, then creates a source release with generated notes. Versions with a prerelease suffix are marked as prereleases.

For a transient failure, rerun the original tag run. Manual workflow dispatch runs validation only. CI leaves existing releases and drafts untouched. For a code fix, merge a new version and push a new tag.
