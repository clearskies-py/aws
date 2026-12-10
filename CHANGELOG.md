# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.6] - 2026-12-10

### Changed
- Encrypt Parameter Store values with a chosen KMS key in [#36](https://github.com/clearskies-py/aws/pull/36)

## [2.1.5] - 2026-12-07

### Changed
- Bump version to v2.1.5 by @github-actions[bot]
- Update dependencies

## [2.1.4] - 2026-10-20

### Added
- Add missing docstrings for docs build

### Changed
- Bump version to v2.1.4 by @github-actions[bot]
- Update dependencies and require certifi 2026.10.19
- Update dependencies

### Fixed
- Make ty pass on all supported Python versions
- Resolve ty diagnostics in sqs_retry and base client
- Export SimpleBodyRouting from endpoints package

## [2.1.3] - 2026-10-13

### Added
- Add missing classes to the config.json
- Add missing docstrings

### Changed
- Bump version to v2.1.3 by @github-actions[bot]
- Update dependencies

### Fixed
- Accept SecretBearer keyword arguments in [#21](https://github.com/clearskies-py/aws/pull/21)
- Tweak doc class list by @cmancone in [#20](https://github.com/clearskies-py/aws/pull/20)

## [2.1.2] - 2026-07-09

### Changed
- Bump version to v2.1.2 by @github-actions[bot]

### Fixed
- Rename Boto3SDK back to Boto3 and fix DI collision by @tnijboer in [#19](https://github.com/clearskies-py/aws/pull/19)
- Fix wrong import

## [2.1.1] - 2026-07-08

### Changed
- Bump version to v2.1.1 by @github-actions[bot]
- Backend permissions by @tnijboer in [#18](https://github.com/clearskies-py/aws/pull/18)
- Update to latest version 0.0.51 in [#17](https://github.com/clearskies-py/aws/pull/17)

## New Contributors
* @tnijboer made their first contribution in [#18](https://github.com/clearskies-py/aws/pull/18)
## [2.1.0] - 2026-06-26

### Added
- Address MR comments by @cmancone

### Changed
- Bump version to v2.1.0 by @github-actions[bot]
- Updates per PR comments by @cmancone in [#15](https://github.com/clearskies-py/aws/pull/15)
- So close by @cmancone
- Delete by @cmancone
- Queries and updates by @cmancone
- Working out dependency tree by @cmancone
- Working through basics of configuration by @cmancone
- Moving along by @cmancone
- Wrong docs url by @cmancone in [#16](https://github.com/clearskies-py/aws/pull/16)

## [2.0.17] - 2026-02-23

### Added
- Add retry for sqs in [#14](https://github.com/clearskies-py/aws/pull/14)
- Add aws clients for di

### Changed
- Bump version to v2.0.17 by @github-actions[bot]

## [2.0.16] - 2026-02-04

### Changed
- Bump version to v2.0.16 by @github-actions[bot]

### Fixed
- Update to clear-skies 2.0.42

## [2.0.15] - 2026-02-03

### Changed
- Bump version to v2.0.15 by @github-actions[bot]

### Fixed
- Paramater not found exception

## [2.0.14] - 2026-01-28

### Added
- Add retry for parameter store

### Changed
- Bump version to v2.0.14 by @github-actions[bot]

### Fixed
- Docs by updating to latest copier version

## [2.0.13] - 2026-01-28

### Added
- Add support for aws secrets

### Changed
- Bump version to v2.0.13 by @github-actions[bot]
- Update dependencies in [#13](https://github.com/clearskies-py/aws/pull/13)
- Update to clearskies >=2.0.39

## [2.0.12] - 2026-01-27

### Added
- Add docs
- Add stepfucntions context with variables to ENV vars

### Changed
- Bump version to v2.0.12 by @github-actions[bot]
- Merge pull request #11 from clearskies-py/stepfunctions-variables by @cmancone in [#11](https://github.com/clearskies-py/aws/pull/11)
- Update docstrings of stepfunctions
- Move Environment to the input output of step functions
- Udpate to QueryResult
- Update to latest copier template

### Fixed
- Ignore dynamodb mypy issues

## [2.0.11] - 2026-01-21

### Changed
- Bump version to v2.0.11 by @github-actions[bot]

### Fixed
- Set correct type for context

### Removed
- Remove black

## [2.0.10] - 2026-01-21

### Changed
- Bump version to v2.0.10 by @github-actions[bot]

### Fixed
- Jinja2 import

## [2.0.9] - 2026-01-14

### Changed
- Bump version to v2.0.9 by @github-actions[bot]
- Lock update
- Check if url is set

### Fixed
- Don't add base class items in [#10](https://github.com/clearskies-py/aws/pull/10)

## [2.0.8] - 2026-01-12

### Changed
- Bump version to v2.0.8 by @github-actions[bot]
- Update clear-skies

### Fixed
- Ssm command

## [2.0.7] - 2026-01-12

### Changed
- Bump version to v2.0.7 by @github-actions[bot]
- Update clear-skies

## [2.0.6] - 2026-01-12

### Changed
- Bump version to v2.0.6 by @github-actions[bot]

### Removed
- Remove handlers

## [2.0.5] - 2026-01-12

### Added
- Add ssm portforwarder in [#9](https://github.com/clearskies-py/aws/pull/9)

### Changed
- Bump version to v2.0.5 by @github-actions[bot]

## [2.0.4] - 2026-01-09

### Added
- Add rds mysql cursor

### Changed
- Bump version to v2.0.4 by @github-actions[bot]
- Use the port forwarder class in [#8](https://github.com/clearskies-py/aws/pull/8)

### Fixed
- Make age dynamic instead of fixed

## [2.0.3] - 2026-01-05

### Added
- Add __init__.py and imports for test module
- Add parameter_store tests
- Add actions
- Add AwsAdditionalConfigAutoImport

### Changed
- Bump version to v2.0.3 by @github-actions[bot]
- Merge pull request #7 from clearskies-py/contexts by @cmancone in [#7](https://github.com/clearskies-py/aws/pull/7)
- Require latest clearskies version per added feature by @cmancone
- Bring up-to-date by @cmancone
- Cleanup/tests by @cmancone
- Working through basics by @cmancone
- Moving along by @cmancone
- Moving along by @cmancone
- Try lambda sqs standard partial batch
- Combine the v1 / v2 gateway to one
- Input outputs
- Use same backend for all
- Mark failing test as broken
- More migration work

### Fixed
- Inverted flag by @cmancone
- Tooling by @cmancone
- Mypy by @cmancone
- Merge in Tom's stuff by @cmancone
- Rewrite sqs test

### Removed
- Remove unneeded dependency
- Remove clearskies_aws.di

## [2.0.2] - 2025-10-30

### Changed
- Bump version to v2.0.2 by @github-actions[bot]
- Update lock file

### Fixed
- Build path
- Build path

## [2.0.1] - 2025-10-21

### Added
- Add simple body routing
- Add parameter_store tests
- Add actions
- Add AwsAdditionalConfigAutoImport

### Changed
- Bump version to v2.0.1 by @github-actions[bot]
- Disable pytest and mypy for now in [#4](https://github.com/clearskies-py/aws/pull/4)
- More updates to get to 2.0 in [#1](https://github.com/clearskies-py/aws/pull/1)
- Moving along by @cmancone
- Try lambda sqs standard partial batch
- Combine the v1 / v2 gateway to one
- Input outputs
- Use same backend for all
- Mark failing test as broken
- More migration work
- First commit: Import from WIP by @cmancone

### Fixed
- Rewrite sqs test

### Removed
- Remove unneeded dependency
- Remove clearskies_aws.di

## New Contributors
* @github-actions[bot] made their first contribution
[2.1.6]: https://github.com/clearskies-py/aws/compare/v2.1.5..v2.1.6
[2.1.5]: https://github.com/clearskies-py/aws/compare/v2.1.4..v2.1.5
[2.1.4]: https://github.com/clearskies-py/aws/compare/v2.1.3..v2.1.4
[2.1.3]: https://github.com/clearskies-py/aws/compare/v2.1.2..v2.1.3
[2.1.2]: https://github.com/clearskies-py/aws/compare/v2.1.1..v2.1.2
[2.1.1]: https://github.com/clearskies-py/aws/compare/v2.1.0..v2.1.1
[2.1.0]: https://github.com/clearskies-py/aws/compare/v2.0.17..v2.1.0
[2.0.17]: https://github.com/clearskies-py/aws/compare/v2.0.16..v2.0.17
[2.0.16]: https://github.com/clearskies-py/aws/compare/v2.0.15..v2.0.16
[2.0.15]: https://github.com/clearskies-py/aws/compare/v2.0.14..v2.0.15
[2.0.14]: https://github.com/clearskies-py/aws/compare/v2.0.13..v2.0.14
[2.0.13]: https://github.com/clearskies-py/aws/compare/v2.0.12..v2.0.13
[2.0.12]: https://github.com/clearskies-py/aws/compare/v2.0.11..v2.0.12
[2.0.11]: https://github.com/clearskies-py/aws/compare/v2.0.10..v2.0.11
[2.0.10]: https://github.com/clearskies-py/aws/compare/v2.0.9..v2.0.10
[2.0.9]: https://github.com/clearskies-py/aws/compare/v2.0.8..v2.0.9
[2.0.8]: https://github.com/clearskies-py/aws/compare/v2.0.7..v2.0.8
[2.0.7]: https://github.com/clearskies-py/aws/compare/v2.0.6..v2.0.7
[2.0.6]: https://github.com/clearskies-py/aws/compare/v2.0.5..v2.0.6
[2.0.5]: https://github.com/clearskies-py/aws/compare/v2.0.4..v2.0.5
[2.0.4]: https://github.com/clearskies-py/aws/compare/v2.0.3..v2.0.4
[2.0.3]: https://github.com/clearskies-py/aws/compare/v2.0.2..v2.0.3
[2.0.2]: https://github.com/clearskies-py/aws/compare/v2.0.1..v2.0.2

<!-- generated by git-cliff -->
