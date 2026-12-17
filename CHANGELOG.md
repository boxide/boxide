# Changelog

## [0.1.4](https://github.com/boxide/boxide/compare/v0.1.11...v0.1.4) (2026-12-11)


### Features

* **boxide-js:** add RBEP v1 TypeScript SDK with SessionCore, backpressure, and cross-platform fixes ([1a88c95](https://github.com/boxide/boxide/commit/1a88c9586174e21cb56ca442a9b85023d0fe22fa))
* **exec:** add Proc title, last_activity_ms, OSC 7501 status, and OSC7577_TOKEN scrubbing ([#31](https://github.com/boxide/boxide/issues/31)) ([9f02b4d](https://github.com/boxide/boxide/commit/9f02b4df35c78485da0554851c609cfaf65bb42b))
* **fs:** add FsWatchControl/FsEventBatch proto, HostFs server, watcher, and Linux FUSE3 client ([#9](https://github.com/boxide/boxide/issues/9)) ([9d15b94](https://github.com/boxide/boxide/commit/9d15b942bbef9bd2ade6d0e793ccf833e2d20e8c))
* **fs:** add vendor-neutral MountOptions knobs and FsClient::cancel ([#29](https://github.com/boxide/boxide/issues/29)) ([4adf127](https://github.com/boxide/boxide/commit/4adf1272b818967d373cde5ecd453aa9487720c1))
* **js:** expose RBEP extensions negotiation, exec onStart hook, and proc.extensions ([#35](https://github.com/boxide/boxide/issues/35)) ([3a04f89](https://github.com/boxide/boxide/commit/3a04f89777942e5d70b722f21b27df2cadb5e02e))
* **napi,js:** expose NativeHostFs bindings, bidirectional StreamOpen, and MirrorHost ([#6](https://github.com/boxide/boxide/issues/6)) ([07211bf](https://github.com/boxide/boxide/commit/07211bfb530ea6a69e6230cd6048372c24d10cb8))
* **protocol-rbep:** add Web Streams ExecProcess and PtySession handles on ClientSession ([a859741](https://github.com/boxide/boxide/commit/a859741a5e98169b9dde08d79491bf906a975130))
* **rbep,exec:** add boxide-rbep full-duplex session and boxide-exec PTY host ([#4](https://github.com/boxide/boxide/issues/4)) ([077ae8f](https://github.com/boxide/boxide/commit/077ae8f30245e84b2b8449e1afba32500b07c522))
* **remote-fs:** add node:fs/promises-style RemoteFs client API ([#37](https://github.com/boxide/boxide/issues/37)) ([040851d](https://github.com/boxide/boxide/commit/040851d68a4a494cdf4b03a14790b8e24839b3a8))
* **remote-fs:** wire NativeHostFs and fs.watch streaming into ExecutorServer ([#33](https://github.com/boxide/boxide/issues/33)) ([6bfd30c](https://github.com/boxide/boxide/commit/6bfd30c9d835f1eeb5235e7fa6c64c578ca82b62))


### Bug Fixes

* **fs,js:** fix non-existent parent traversal classification and preserve native loader errors ([a048986](https://github.com/boxide/boxide/commit/a048986805972cb1864a5feb1c444fc2d0cbc94b))
* **release:** pass --output-dir ./artifacts --npm-dir ./npm to napi artifacts ([#25](https://github.com/boxide/boxide/issues/25)) ([be0496d](https://github.com/boxide/boxide/commit/be0496dde43f6d1c37f2192ab75e24e19b4c6a19))
* **release:** use node lts/* (npm 11+) for npm OIDC Trusted Publishing ([#27](https://github.com/boxide/boxide/issues/27)) ([f4dd00f](https://github.com/boxide/boxide/commit/f4dd00fd992b48c44954d7d49392be8669420b25))


### Miscellaneous Chores

* release 0.1.2 ([685da12](https://github.com/boxide/boxide/commit/685da12d55963b8fd2d0b24fcbd5a205952f7fed))
* release 0.1.3 ([e0b1066](https://github.com/boxide/boxide/commit/e0b1066a87ce3f72fec5eec27364553cd4c7ae11))
* release 0.1.4 ([7925f05](https://github.com/boxide/boxide/commit/7925f05067974ea7b81419f6c24a4643375745ee))

## [0.1.11](https://github.com/boxide/boxide/compare/v0.1.10...v0.1.11) (2026-12-11)


### Features

* **remote-fs:** add node:fs/promises-style RemoteFs client API ([#37](https://github.com/boxide/boxide/issues/37)) ([040851d](https://github.com/boxide/boxide/commit/040851d68a4a494cdf4b03a14790b8e24839b3a8))

## [0.1.10](https://github.com/boxide/boxide/compare/v0.1.9...v0.1.10) (2026-12-11)


### Features

* **js:** expose RBEP extensions negotiation, exec onStart hook, and proc.extensions ([#35](https://github.com/boxide/boxide/issues/35)) ([3a04f89](https://github.com/boxide/boxide/commit/3a04f89777942e5d70b722f21b27df2cadb5e02e))

## [0.1.9](https://github.com/boxide/boxide/compare/v0.1.8...v0.1.9) (2026-12-10)


### Features

* **remote-fs:** wire NativeHostFs and fs.watch streaming into ExecutorServer ([#33](https://github.com/boxide/boxide/issues/33)) ([6bfd30c](https://github.com/boxide/boxide/commit/6bfd30c9d835f1eeb5235e7fa6c64c578ca82b62))

## [0.1.8](https://github.com/boxide/boxide/compare/v0.1.7...v0.1.8) (2026-12-10)


### Features

* **exec:** add Proc title, last_activity_ms, OSC 7501 status, and OSC7577_TOKEN scrubbing ([#31](https://github.com/boxide/boxide/issues/31)) ([9f02b4d](https://github.com/boxide/boxide/commit/9f02b4df35c78485da0554851c609cfaf65bb42b))

## [0.1.7](https://github.com/boxide/boxide/compare/v0.1.6...v0.1.7) (2026-12-10)


### Features

* **fs:** add vendor-neutral MountOptions knobs and FsClient::cancel ([#29](https://github.com/boxide/boxide/issues/29)) ([4adf127](https://github.com/boxide/boxide/commit/4adf1272b818967d373cde5ecd453aa9487720c1))

## [0.1.6](https://github.com/boxide/boxide/compare/v0.1.5...v0.1.6) (2026-12-10)


### Bug Fixes

* **release:** use node lts/* (npm 11+) for npm OIDC Trusted Publishing ([#27](https://github.com/boxide/boxide/issues/27)) ([f4dd00f](https://github.com/boxide/boxide/commit/f4dd00fd992b48c44954d7d49392be8669420b25))

## [0.1.5](https://github.com/boxide/boxide/compare/v0.1.4...v0.1.5) (2026-12-10)


### Bug Fixes

* **release:** pass --output-dir ./artifacts --npm-dir ./npm to napi artifacts ([#25](https://github.com/boxide/boxide/issues/25)) ([be0496d](https://github.com/boxide/boxide/commit/be0496dde43f6d1c37f2192ab75e24e19b4c6a19))

## [0.1.4](https://github.com/boxide/boxide/compare/v0.1.3...v0.1.4) (2026-12-10)


### Miscellaneous Chores

* release 0.1.4 ([7925f05](https://github.com/boxide/boxide/commit/7925f05067974ea7b81419f6c24a4643375745ee))

## [0.1.3](https://github.com/boxide/boxide/compare/v0.1.2...v0.1.3) (2026-12-10)


### Miscellaneous Chores

* release 0.1.3 ([e0b1066](https://github.com/boxide/boxide/commit/e0b1066a87ce3f72fec5eec27364553cd4c7ae11))

## [0.1.2](https://github.com/boxide/boxide/compare/v0.1.1...v0.1.2) (2026-12-10)


### Miscellaneous Chores

* release 0.1.2 ([685da12](https://github.com/boxide/boxide/commit/685da12d55963b8fd2d0b24fcbd5a205952f7fed))
