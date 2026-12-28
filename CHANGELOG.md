# Changelog

## [0.6.0](https://github.com/gabrosys/pgotlp/compare/v0.5.0...v0.6.0) (2026-12-28)


### Features

* **engine:** resume after a restart ([#23](https://github.com/gabrosys/pgotlp/issues/23)) ([81d1082](https://github.com/gabrosys/pgotlp/commit/81d1082704d64156748658e8da27df2eef2a8aca))

## [0.5.0](https://github.com/gabrosys/pgotlp/compare/v0.4.0...v0.5.0) (2026-12-28)


### Features

* **settings:** keep connections open, opt-in ([#21](https://github.com/gabrosys/pgotlp/issues/21)) ([e0e62a6](https://github.com/gabrosys/pgotlp/commit/e0e62a62058773e6c7ac1c802f1c2ec2c9e9dc98))

## [0.4.0](https://github.com/gabrosys/pgotlp/compare/v0.3.1...v0.4.0) (2026-12-27)


### ⚠ BREAKING CHANGES

* stop old metric values and lost events ([#19](https://github.com/gabrosys/pgotlp/issues/19))

### Bug Fixes

* stop old metric values and lost events ([#19](https://github.com/gabrosys/pgotlp/issues/19)) ([4ed463a](https://github.com/gabrosys/pgotlp/commit/4ed463ad7e9033b35ace9fe7d86ccb9c5657a4a6))

## [0.3.1](https://github.com/gabrosys/pgotlp/compare/v0.3.0...v0.3.1) (2026-12-27)


### Performance Improvements

* **pg:** set the limits once per connection ([#17](https://github.com/gabrosys/pgotlp/issues/17)) ([6992a36](https://github.com/gabrosys/pgotlp/commit/6992a364a81af13840b3448ab6c65cc6adf3b4be))

## [0.3.0](https://github.com/gabrosys/pgotlp/compare/v0.2.4...v0.3.0) (2026-12-26)


### ⚠ BREAKING CHANGES

* **engine:** share connections, add a slow lane ([#15](https://github.com/gabrosys/pgotlp/issues/15))

### Features

* **engine:** share connections, add a slow lane ([#15](https://github.com/gabrosys/pgotlp/issues/15)) ([da387a6](https://github.com/gabrosys/pgotlp/commit/da387a68aeef5df8790efb61ba2f85814205b779))

## [0.2.4](https://github.com/gabrosys/pgotlp/compare/v0.2.3...v0.2.4) (2026-12-26)


### Bug Fixes

* **serverlog:** redact passwords in nested SQL ([#12](https://github.com/gabrosys/pgotlp/issues/12)) ([97aa5fc](https://github.com/gabrosys/pgotlp/commit/97aa5fc7f22b9c49b64dc66688ea013d20256889))

## [0.2.3](https://github.com/gabrosys/pgotlp/compare/v0.2.2...v0.2.3) (2026-12-11)


### Bug Fixes

* **export:** stabilize timeout handling and tests ([#8](https://github.com/gabrosys/pgotlp/issues/8)) ([0877aa9](https://github.com/gabrosys/pgotlp/commit/0877aa9b2b87a6f2515a4295acfa8925e0faa644))

## [0.2.2](https://github.com/gabrosys/pgotlp/compare/v0.2.1...v0.2.2) (2026-12-10)


### Bug Fixes

* **deps:** update all dependencies ([#6](https://github.com/gabrosys/pgotlp/issues/6)) ([9a0bab8](https://github.com/gabrosys/pgotlp/commit/9a0bab8a4b25102d47d9be464dc80144a3def93f))

## [0.2.1](https://github.com/gabrosys/pgotlp/compare/v0.2.0...v0.2.1) (2026-12-10)


### Bug Fixes

* **engine:** correct redaction, export and reload ([#4](https://github.com/gabrosys/pgotlp/issues/4)) ([ee351ec](https://github.com/gabrosys/pgotlp/commit/ee351ec8b552076152832e95b90c01c89eb4e40f))

## [0.2.0](https://github.com/gabrosys/pgotlp/compare/v0.1.0...v0.2.0) (2026-12-06)


### Features

* **serverlog:** export the postgresql server log ([#2](https://github.com/gabrosys/pgotlp/issues/2)) ([1abab07](https://github.com/gabrosys/pgotlp/commit/1abab07af8904784a6d3dc2d85d1992fe1edd48a))

## 0.1.0 (2026-12-05)


### Features

* **engine:** add query metrics and events export ([51b98d8](https://github.com/gabrosys/pgotlp/commit/51b98d847797bf52eccc0d873504f5e3e5bdc819))
