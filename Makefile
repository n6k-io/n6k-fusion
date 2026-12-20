.PHONY: tags
tags:
	@scripts/tag_release.sh

.PHONY: major
major:
	uv version --bump major --no-sync
	$(MAKE) match

.PHONY: minor
minor:
	uv version --bump minor --no-sync
	$(MAKE) match

.PHONY: patch
patch:
	uv version --bump patch --no-sync
	$(MAKE) match

.PHONY: match
match:
	sed -i '' 's/^version = ".*"/version = "$(shell uv version --short)"/' Cargo.toml
	cargo update --workspace
	uv lock
