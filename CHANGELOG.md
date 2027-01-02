# Changelog

All notable changes to this project will be documented in this file.


## [1.1.1] - 2027-01-02

- ci: run a job with the release binary
- fix: do not crash on a uatu message in the x86_64 release build


## [1.1.0] - 2027-01-02

- fix: be strict about state and output while the config is broken (#124)
- fix: tell an unusable config location from no config (#117)
- fix: keep config values out of runtime messages (#116)
- fix: leave state alone when the config file is unusable (#105)
- fix: let the job inherit the signals that uatu was started with ignored (#110)
- fix: see the job end when SIGCHLD is inherited ignored (#104)
- refactor: make the long-run alert one state (#101)
- fix: record a run's result once, also after a stale mark (#100)
- fix: say in failure alerts when the captured output is incomplete (#109)
- fix: settle deliveries only through a claim (#103)
- refactor: admit digest entries through one fitting step (#99)
- fix: pick each schema step under the lock that applies it (#96)
- docs: split the install steps so the repository is added once (#123)
- fix: do not let a stuck or size-limited stderr hold the job (#119)
- fix: survive an unwritable stdout in every command but run (#112)
- fix: survive an unwritable stderr (#106)
- perf: redact and store captured output in blocks of lines (#114)
- refactor: make the capture sink phase explicit (#97)
- fix: report lost output and notice at once that its reader is gone (#120)
- fix: bound the wait for a detached child that never stops writing (#107)
- fix: do not record detached children when cron closes the output early (#98)
- deps: Lock file maintenance (#122)
- deps: Update patch/minor dependencies (#121)
- deps: Lock file maintenance (#95)
- deps: Update patch/minor dependencies (#94)


## [1.0.3] - 2026-12-18

- build: add a pacman package (#90)
- deps: Update patch/minor dependencies (#88)
- deps: Lock file maintenance (#89)


## [1.0.2] - 2026-12-15

- build: include LICENSE in the release archive (#86)
- deps: Update patch/minor dependencies (#84)
- deps: Lock file maintenance (#85)
- deps: Update patch/minor dependencies (#82)
- deps: Lock file maintenance (#83)


## [1.0.1] - 2026-12-03

- docs: remove the tarball install instructions
- docs: drop the RHEL 8 note from the install instructions
- feat: publish .deb and .rpm packages to a signed package repository


## [1.0.0] - 2026-11-29

- chore(renovate): run on fridays and tidy config
- docs: install from GitHub Releases
- chore: drop macOS support
- chore: require rust 1.100
- chore: drop external spec references, prune tests, simplify README
- deps: Lock file maintenance (#78)
- deps: Update patch/minor dependencies (#77)
- fix(capture): count tail bytes lost to a failed end-of-run write as omitted
- refactor: untangle state, delivery, config and command layers
- deps: Lock file maintenance (#76)
- deps: Update patch/minor dependencies (#74)
- deps: Update Rust crate jiff to v1 (#75)
- deps: Lock file maintenance (#73)
- deps: Update patch/minor dependencies (#72)
- deps: Lock file maintenance (#71)
- deps: Update patch/minor dependencies (#70)
- deps: Lock file maintenance (#69)
- deps: Update Rust crate rusqlite to 0.41.1 (#68)
- deps: Lock file maintenance (#67)
- deps: Update patch/minor dependencies (#66)
- deps: Lock file maintenance (#65)
- deps: Update patch/minor dependencies (#64)
- deps: Lock file maintenance (#63)
- deps: Update patch/minor dependencies (#62)
- deps: Lock file maintenance (#61)
- deps: Lock file maintenance (#60)
- deps: Update Rust crate rand to 0.10.3 (#59)
- chore: delete CLAUDE.md symlink
- deps: Lock file maintenance (#58)
- fix: preserve job execution when output workers fail
- chore: migrate project to Rust 2024 edition


## [0.1.1-alpha.9] - 2026-09-18

- deps: Lock file maintenance (#56)
- deps: Update patch/minor dependencies (#55)
- fix: limit digest successes and clarify omission counts
- deps: Lock file maintenance (#54)
- deps: Update patch/minor dependencies (#53)
- deps: Lock file maintenance (#52)
- deps: Update Rust crate toml to 1.1.5 (#51)


## [0.1.1-alpha.8] - 2026-09-02

- deps: Lock file maintenance (#49)
- chore: remove .DS_Store
- feat(digest): render Discord digests with markdown structure (#48)
- deps: Lock file maintenance (#47)


## [0.1.1-alpha.7] - 2026-08-19

- Revert "chore: release v0.1.1-alpha.7 (#44)" (#45)
- ci: use cross for musl builds
- Refactor digest notifications and configuration workflows (#43)
- deps: Lock file maintenance (#42)
- deps: Update Rust crate rusqlite to 0.40.2 (#41)
- deps: Lock file maintenance (#40)
- deps: Update patch/minor dependencies (#39)
- deps: Lock file maintenance (#38)
- deps: Update patch/minor dependencies (#37)
- chore: schedule Renovate updates for Saturday mornings


## [0.1.1-alpha.6] - 2026-07-27

- deps: Update Rust crate jiff to 0.2.35 (#35)
- deps: Lock file maintenance (#34)
- deps: Update patch/minor dependencies (#33)
- deps: Update Rust crate serde_json to 1.0.151 (#32)
- deps: Update Rust crate jiff to 0.2.34 (#31)
- deps: Update patch/minor dependencies (#30)
- deps: Update Rust crate anyhow to 1.0.104 (#29)
- deps: Lock file maintenance (#28)
- deps: Update patch/minor dependencies (#27)
- deps: Update Rust crate ulid to v3 (#26)
- deps: Update Rust crate toml to 1.1.3 (#25)
- deps: Update Rust crate ulid to v2 (#24)
- deps: Lock file maintenance (#23)
- deps: Update Rust crate regex to 1.13.0 (#22)
- deps: Update Rust crate jiff to 0.2.32 (#21)
- deps: Lock file maintenance (#20)
- deps: Update Rust crate rand to 0.10.2 (#19)
- deps: Update Rust crate jiff to 0.2.31 (#18)
- deps: Lock file maintenance (#17)
- deps: Update Rust crate anyhow to 1.0.103 (#16)


## [0.1.1-alpha.5] - 2026-06-23

- feat(config): cover digest options in the interactive wizard (#14)
- deps: Update patch/minor dependencies to 0.2.29 (#13)
- deps: Lock file maintenance (#12)


## [0.1.1-alpha.4] - 2026-06-18

- deps: Update actions/checkout action to v7 (#10)


## [0.1.1-alpha.3] - 2026-06-18

- chore: require rust 1.96
- deps: Lock file maintenance (#8)
- chore: align cli infra
- feat(config): interactive configuration wizard (#7)
- feat: add digest notification cadence controls (#6)
- deps: Update patch/minor dependencies (#5)
- deps: Update Rust crate toml to v1 (#3)
- chore(license): remove appendix


## [0.1.1-alpha.2] - 2026-06-15

- Switch release workflow to gh release create

## [0.1.1-alpha.1] - 2026-06-15

- Split CI lint/test and move release publishing
- docs: add AGENTS.md (CLAUDE.md symlink) for coding agents
- init: create config 0600 and config dir 0700
- report: redact delivery errors before storing last_error
- report: parse Retry-After totally; saturate duration→ms casts
- Fix CI: clippy lint, and a fresh-db WAL-conversion race losing runs
- first commit

