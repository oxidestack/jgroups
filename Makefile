PY ?= python3
HOOKS_DIR ?= $(shell git rev-parse --git-path hooks)

.PHONY: test lint doc msrv deny public-check commits-check release-notes release-check publish-dry-run tools-test tally hooks site site-versions

test: ## unit and integration tests
	cargo test --all-features

lint: ## clippy, warnings are errors
	cargo clippy --all-targets --all-features -- -D warnings

doc: ## the API documentation, rustdoc's warnings are errors
	RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features

# Cargo.toml's rust-version, checked on exactly that toolchain: the toolchain is asserted first, so a bumped image
# cannot pass for it. The CI job runs it in that version's image; locally, with that toolchain first on PATH.
msrv: ## every target checked on Cargo.toml's rust-version
	@want=$$(sed -n 's/^rust-version = "\(.*\)"$$/\1/p' Cargo.toml); have=$$(rustc --version); \
	case "$$have" in "rustc $$want "* | "rustc $$want.0 "*) echo "msrv: $$have, rust-version $$want" ;; \
	*) echo "msrv: rustc is '$$have', Cargo.toml's rust-version is '$$want'" >&2; exit 1 ;; esac
	cargo check --locked --all-targets --all-features

deny: ## licences, advisories and sources against deny.toml (cargo install cargo-deny --locked)
	cargo deny check

# The publication gate: no private name, local path, internal host or worklog reference in a tracked file or an
# unpushed commit message. PUBLIC_DENYLIST=<file>|none (none runs the built-in half alone).
public-check: ## fail on a private name, a local path, an internal host or a worklog reference
	$(if $(PUBLIC_DENYLIST),PUBLIC_DENYLIST='$(PUBLIC_DENYLIST)') $(PY) tools/public/public_check.py $(if $(PUSH),--pre-push $(PUSH))

# The commit-message gate (tools/lint/commits.py, CONTRIBUTING.md "Commit messages"): its fixtures, then every commit
# after the base. The pre-push hook calls it with PUSH=<remote> and git's ref lines on stdin.
commits-check: ## the commit messages after the base; PUSH=<remote> with git's pre-push ref lines on stdin: the pushed ones
	$(PY) tools/lint/commits.py $(if $(PUSH),--pre-push $(PUSH))

release-notes: ## draft the next release's section at the top of CHANGELOG.md (git-cliff in Docker); REPO=<dir> drafts another repository's
	sh tools/release/release-notes.sh $(REPO)

# The documentation site (site/README.md): Astro Starlight over README.md and docs/guide/, built into site/dist/ in the
# node image pinned here by digest (node 22), so no host needs node. A broken internal link or anchor fails it.
SITE_NODE_IMAGE ?= node:22-alpine@sha256:1314fb30ec37592d5845e5a160d522c0e680972aa534549940b8d73bde88481a
site: ## the documentation site into site/dist/ (node in the pinned image); a broken internal link fails it
	docker run --rm --name jgroups-site-$$$$ --user "$$(id -u):$$(id -g)" -e HOME=/tmp -v "$(CURDIR):/src" -w /src \
		$(SITE_NODE_IMAGE) sh site/build.sh

# Every release's documentation under target/site/pages/ as GitHub Pages serves it: the latest at the root, each minor
# under /<x.y>/, a version picker and an outdated-version banner (site/README.md, "Versions"). With no release tag it
# builds the working tree at the root alone. extract.sh needs git, so it runs on the host; build.sh in the node image.
site-versions: ## every release's documentation into target/site/pages/, as GitHub Pages serves it
	sh site/versions/extract.sh
	docker run --rm --name jgroups-site-versions-$$$$ --user "$$(id -u):$$(id -g)" -e HOME=/tmp -v "$(CURDIR):/src" -w /src \
		$(SITE_NODE_IMAGE) sh site/versions/build.sh

# The release (.github/workflows/release.yml, tools/release/release.py). The gate a tag passes before anything is
# published: the tag's version in Cargo.toml, CHANGELOG.md's section and the upgrade guide's for a release, and every
# sibling repository's crate this one depends on already on crates.io. Without TAG, the gate of the manual dry run.
release-check: ## the release gate for TAG=v<version> (a pre-release: v<version>-rc.N); without TAG, the dry run's
	$(PY) tools/release/release.py check $(if $(TAG),$(TAG),--dry-run)

publish-dry-run: ## cargo publish --dry-run of what a tag publishes; nothing is uploaded
	$(PY) tools/release/release.py publish --dry-run

# The tally of upstream's tests (docs/upstream-tests.md): `cargo test`, then per upstream class what is ported and what
# passed. It needs upstream/ (git submodule update --init upstream).
tally: ## cargo test, tallied per upstream test class; fails on a test tests/upstream_map.tsv does not name
	$(PY) tools/tally/tally.py

tools-test: ## the tests of tools/ and of what judges a run
	$(PY) -m unittest discover -s tools/public
	$(PY) -m unittest discover -s tools/lint
	$(PY) -m unittest discover -s tools/release
	$(PY) -m unittest discover -s tools/tally
	$(PY) -m unittest discover -s upstream-tools/kill-survivors

hooks: ## install the pre-push hook: make public-check and make commits-check before every push
	@mkdir -p '$(HOOKS_DIR)'
	@if [ -e '$(HOOKS_DIR)/pre-push' ] && ! cmp -s tools/public/pre-push '$(HOOKS_DIR)/pre-push'; then \
		echo "hooks: $(HOOKS_DIR)/pre-push exists and differs from tools/public/pre-push; move it away first" >&2; exit 1; fi
	install -m 755 tools/public/pre-push '$(HOOKS_DIR)/pre-push'
