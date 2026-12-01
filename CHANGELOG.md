# Changelog

## [0.3.4](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.3.3...v0.3.4) (2026-12-01)


### Bug Fixes

* apply exportConfig.settings and allow partial failures to exit 0 ([#70](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/70)) ([e948308](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/e948308e4c065c02f7a2cace3f095ff289d449d2))
* pass collection options through and export only own partitions ([#73](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/73)) ([9511396](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/9511396d5fb78a2ae9577bb7d9f109c4df5c863e))


### Chores

* **deps:** bump astral-sh/setup-uv from 10.3.3 to 10.4.0 in the minor-and-patch group across 1 directory ([#64](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/64)) ([b73e24d](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/b73e24d3f758091aa317824f3518edc1bc157bba))
* **deps:** bump smart-open from 9.0.5 to 10.0.0 ([#66](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/66)) ([3f96ade](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/3f96ade32417add551be54cef2dc1ba4a295ae27))
* **deps:** bump the minor-and-patch group across 1 directory with 14 updates ([#72](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/72)) ([2cb618b](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/2cb618b28174e2621a416ed6f5f21062bf2b5370))
* **deps:** bump types-psutil from 7.2.2.20261111 to 7.2.2.20261122 ([#68](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/68)) ([b4e29ae](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/b4e29ae52b8180dc032b5fbdd2bfa311af1587ab))
* **deps:** bump types-pyyaml from 6.0.12.20261113 to 6.0.12.20261122 ([#67](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/67)) ([f072249](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/f072249cbbe103807f307a389cf1431272d781d8))
* release the app and the chart with one version ([#74](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/74)) ([9255db8](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/9255db8103601fe57c8418e85d645b10913ff027))

## [0.3.3](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.3.2...v0.3.3) (2026-11-30)


### Bug Fixes

* **deps:** move to stac-geoparquet 0.9.0 ([#63](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/63)) ([467f511](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/467f511f9d2cd24323df1cb0187dd0c84a33328f))
* **docker:** build psycopg against Debian's libpq ([#56](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/56)) ([60b2d56](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/60b2d56eadf32018816c910375dcae126ec61ab4))


### Chores

* **deps:** bump azure/setup-helm from 5.0.1 to 5.1.0 in the minor-and-patch group ([#58](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/58)) ([a4e0d92](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/a4e0d9233616bdb8de5a894c69f3902820d1578d))
* **deps:** bump docker/login-action from 4.7.0 to 4.8.0 in the minor-and-patch group ([#54](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/54)) ([a0eac6a](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/a0eac6ab276e06e01ccbb8ca445c997b155ca313))
* **deps:** bump the minor-and-patch group across 1 directory with 12 updates ([#62](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/62)) ([19f1d4b](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/19f1d4bac49043e63cf8db54005cf08780a67b4c))
* **deps:** bump the minor-and-patch group with 5 updates ([#55](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/55)) ([2d5ec7b](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/2d5ec7b687069d7bbf8c891dd3c531b1fc710b23))
* **deps:** bump types-psutil from 7.2.2.20260906 to 7.2.2.20261111 ([#61](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/61)) ([7b7a1e2](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/7b7a1e200d02a7e7cdad343f81a3ee8616a79752))
* **deps:** bump types-pyyaml from 6.0.12.20261103 to 6.0.12.20261113 ([#60](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/60)) ([799b758](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/799b7581857432aadc88e7e785ea18ee5cf9d61c))

## [0.3.2](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.3.1...v0.3.2) (2026-11-11)


### Bug Fixes

* **deps:** bump python from `e695ab1` to `5e2bdb1` ([#50](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/50)) ([8a97b7e](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/8a97b7ec3b4c0a3d5f5267640c9b6de33787c67e))
* **docker:** build the runtime image from uv.lock without build tools ([#40](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/40)) ([f9970ec](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/f9970eca5d19a0b32be5545f9341d0cf2271f277))


### Chores

* **deps:** bump astral-sh/setup-uv ([#44](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/44)) ([4c65b39](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/4c65b39f83d1b0c83132e1a0ffecb7656559e010))
* **deps:** bump astral-sh/setup-uv from 8.3.2 to 10.3.0 ([37dbaeb](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/37dbaeb24408c683d2ea113cc849e46902623e7f))
* **deps:** bump astral-sh/setup-uv from 8.3.2 to 10.3.0 ([d6274fb](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d6274fb88061b31338abb3f26d897153fc107c79))
* **deps:** bump mypy from 1.20.2 to 2.4.1 ([#53](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/53)) ([4c9c576](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/4c9c576466316a19b6dad737e10b39b2ff36ca8e))
* **deps:** bump pyarrow from 24.0.0 to 26.0.0 ([#49](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/49)) ([d45ccf4](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d45ccf46b69515c5572822cd62119ed068987e9f))
* **deps:** bump python-dateutil from 2.9.0.post0 to 4.0.0 ([#46](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/46)) ([46cc628](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/46cc628736caab2ba0bc09d394d7ea2eb9f15588))
* **deps:** bump smart-open from 7.6.0 to 9.0.1 ([#47](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/47)) ([fc3f5ed](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/fc3f5ed78f0bff0728651e63a907853fee5ed741))
* **deps:** bump stac-geoparquet ([87b92a3](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/87b92a3663888dd583dfcf6dece67a4cec427727))
* **deps:** bump stac-geoparquet from 0.8.2 to 0.8.3 in the minor-and-patch group ([46465e3](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/46465e3719211604771bb45ff68244a1859e232c))
* **deps:** bump the minor-and-patch group across 1 directory with 3 updates ([85dd305](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/85dd30532f0b301c06a1a147d492605547754106))
* **deps:** bump the minor-and-patch group across 1 directory with 3 updates ([06b53db](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/06b53dbc048dbd77756f3774170759f05412686b))
* **deps:** bump the minor-and-patch group with 33 updates ([#45](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/45)) ([3d4aa45](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/3d4aa45cdddb083c002738878125d07862ba9ae5))
* **deps:** bump the minor-and-patch group with 4 updates ([#51](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/51)) ([608fbbc](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/608fbbc7edb440fda3dd8e6d3b5ea7276160db69))
* **deps:** bump the uv group across 1 directory with 4 updates ([d3b6885](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d3b688524bf47caf7fde9fb209b7ca08e0b8dd35))
* **deps:** bump the uv group across 1 directory with 4 updates ([8e82eb9](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/8e82eb90b7a94598f2c05aaf88203ada28c5ecdd))
* **deps:** bump types-pyyaml from 6.0.12.20260408 to 6.0.12.20261030 ([#48](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/48)) ([95537f4](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/95537f4872efafa3c247cb520ee1a900632ad8ce))
* **deps:** bump types-pyyaml from 6.0.12.20261030 to 6.0.12.20261103 ([#52](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/52)) ([eadf25c](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/eadf25cce412847d0168ca6dc5f08096d8f99e1b))


### CI/CD

* **dependabot:** update uv.lock and transitive packages ([#41](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/41)) ([544405e](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/544405eec0596cf5ea7fb263f496e775450f9456))

## [0.3.1](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.3.0...v0.3.1) (2026-10-15)


### Bug Fixes

* stream exports with a collection-wide schema; handle empty structs and list/scalar mixes. ([#33](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/33)) ([e293fad](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/e293fadc56fbc2183aa2a578ea47e563a706519e))

## [0.3.0](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.2.4...v0.3.0) (2026-10-13)


### Features

* support abfs:// output via AzureFileSystem ([#31](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/31)) ([bb3ce4f](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/bb3ce4f49f0650f0a86a29b7c5c4c29391a560d8))


### Bug Fixes

* integration tests s3 server. ([#32](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/32)) ([f74d8ac](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/f74d8acca00c7e790eb59469aa36df40fbc8f126))


### Chores

* **deps:** bump actions/checkout from 6.0.2 to 7.0.1 ([#30](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/30)) ([4e540bd](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/4e540bd2e2488ccb510e7f3734cdd9f2934e0342))
* **deps:** bump actions/setup-python from 6.3.0 to 7.0.0 ([#29](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/29)) ([59d4287](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/59d42877fb48a82945e6f754f078b241bd9916f5))
* **deps:** bump astral-sh/setup-uv from 7 to 8.3.2 ([#28](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/28)) ([b260928](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/b26092853caf72e8da5015d010c33dc2412e4985))
* **deps:** bump the minor-and-patch group across 1 directory with 5 updates ([#25](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/25)) ([58c3f58](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/58c3f58453b1a6ad605e46dd58086408da750eb3))
* **deps:** bump the minor-and-patch group with 3 updates ([#27](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/27)) ([d885d4d](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d885d4d51f8ad897ea34f7752902a7c8f1c66349))

## [0.2.4](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.2.3...v0.2.4) (2026-05-05)


### Bug Fixes

* incremental export dir structure. ([#21](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/21)) ([f4513d4](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/f4513d4c964947beea95e8088ce5a839d48a57e1))

## [0.2.3](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.2.2...v0.2.3) (2026-05-05)


### Bug Fixes

* incremental export file structure. ([90b9243](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/90b9243938298ab102111aa1ac20bb6b6c166736))

## [0.2.2](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.2.1...v0.2.2) (2026-05-05)


### Bug Fixes

* consistant use of uv. ([d140097](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d140097838122299df53ae58984c8c1a539606b0))
* handling for empty collections. ([#15](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/15)) ([5493933](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/5493933aef5b41b2b4b31543e7d50363b12918a8))
* python dependencies for dependabot. ([73d595a](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/73d595ad21a2aee998efc2093f0ab313c050122e))


### Chores

* **deps:** bump googleapis/release-please-action from 4.4.0 to 5.0.0 ([#18](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/18)) ([3cba6c6](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/3cba6c6f02bba5182e9b68655bcd7b1b1a9dbb2b))

## [0.2.1](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.2.0...v0.2.1) (2026-05-05)


### Bug Fixes

* resolve mypy type checking errors. ([8d554a1](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/8d554a19ed51edb46cbdce0311e3da604469a986))


### Chores

* **deps:** bump actions/checkout from 4.3.1 to 6.0.2 ([#12](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/12)) ([665161f](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/665161f81b9137eabd66c5adf61a31313db65f9a))
* **deps:** bump astral-sh/setup-uv from 5 to 7 ([#13](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/13)) ([d146379](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/d146379b133fd3bc77eba0ddd44f514838b8c96a))
* **deps:** bump azure/setup-helm from 4.3.1 to 5.0.0 ([#9](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/9)) ([691f787](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/691f787c8e9e7f5c8345cf47eb4f8d2cffb85598))
* **deps:** bump docker/build-push-action from 5.4.0 to 7.1.0 ([#11](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/11)) ([6c180a8](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/6c180a8fb4cb7462c6b3be7fd84046cd15068581))
* **deps:** bump docker/login-action from 3.7.0 to 4.1.0 ([#14](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/14)) ([0c75ab2](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/0c75ab21701158797f5f4b327004854b5695c41a))
* **deps:** bump docker/metadata-action from 5.10.0 to 6.0.0 ([#10](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/10)) ([4a80cf5](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/4a80cf5d1d8a98d4f2bdf880ef3ddb157c8debec))
* upgraded python dependencies. ([91d18f9](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/91d18f9ef94613a4259922f0704a2b1ef46e51ad))


### CI/CD

* add Dependabot for GitHub Actions version updates ([#7](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/7)) ([0285a3a](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/0285a3a44d17bdcb5e39f8c916da04391715f95c))
* pin GitHub Actions to SHA digests ([#6](https://github.com/developmentseed/pgstac-geoparquet-exporter/issues/6)) ([bc4bf89](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/bc4bf89f4246e278ada00064a1c49f32202938df))

## [0.2.0](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.1.3...v0.2.0) (2026-03-12)


### Features

* added export all collections. ([b1eaf8e](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/b1eaf8e3e5ce79952b6302ef703b941a6f739dcb))

## [0.1.3](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.1.2...v0.1.3) (2026-03-12)


### Bug Fixes

* docker image push on release. ([6b59fff](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/6b59fff8874bdc67b8ec1a6266dcf7219bd8a9a3))

## [0.1.2](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.1.1...v0.1.2) (2026-03-12)


### Bug Fixes

* docker image psuh on release. ([7570701](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/7570701483317a102191936d8b92193e4df747e9))

## [0.1.1](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.1.0...v0.1.1) (2026-03-12)


### Bug Fixes

* docker image push on release. ([a33516d](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/a33516d957cca26d50ba9cef6b272537a02ad1d6))


### Tests

* added data and actual export to integration tests. ([46ebce1](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/46ebce15f2ba7d39e09ed3e0137cfdca148de3ae))

## [0.1.0](https://github.com/developmentseed/pgstac-geoparquet-exporter/compare/v0.0.1...v0.1.0) (2026-03-09)


### Features

* added basic exporter functionality and tests. ([93325cf](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/93325cfcca29d0b7f7c6644c88bfc1f0851cfe0e))
* added Docker container. ([a9740e9](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/a9740e9dca80b73830893b9cbd391471c4c0158f))
* **chart:** added basic helm chart. ([0873bce](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/0873bce42946ed030d4f75e0508aa958d7c99c88))


### Chores

* added .gitgignore. ([1de71d0](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/1de71d048437c69054ec90ec8452f9b7ee0826d6))
* added MIT license. ([4ca3d62](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/4ca3d62ace0034ea1b85db51dae9a940102dcf2b))
* added python project structure. ([8afbf40](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/8afbf4032b79ce0b4c984f61716364c0ae831f21))
* added README.md. ([c9fb8e0](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/c9fb8e07770385fbbca33a02cf9ab0d15abaf518))
* added release-please. ([e0191b6](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/e0191b6c80d8e35d44189993ffa355b72fc711f2))
* added uv.lock. ([dc666e8](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/dc666e88608eb5f5320446ae95828d5fc758b1d2))


### CI/CD

* added integration tests. ([20d96d6](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/20d96d6f2a3e5e04c8e3ae1d8b85f84ae71b2d6d))
* added pytest and mypy. ([02ec65e](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/02ec65e705fa4ef112a11d185f9467dc4f4469bc))
* added workflow to run pre-commit. ([8c4abae](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/8c4abae73f64e61923c7746b95a012d555769bac))


### Tests

* added liniting and formatting checks with pre-commit. ([b01593c](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/b01593cfa492d1bd3d7236290149e168ce302196))
* added python test structure. ([3ad4a58](https://github.com/developmentseed/pgstac-geoparquet-exporter/commit/3ad4a58813eccb4171e3a81f1a5c7450800a8e34))
