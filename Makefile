# automation-examples -- root tooling (lambda v3). A uv workspace of example lambdas:
# dev tasks run in the workspace .venv via `uv run`; images via plain `docker build`.

# Image registry: dev by default; append REGISTRY=onedata for the public image.
DEV_REGISTRY    := docker.onedata.org
PUBLIC_REGISTRY := onedata
REGISTRY        ?= $(DEV_REGISTRY)

# The base image's tag (v3) moves, so every build pulls it first. `PULL=` builds on the
# copy this machine holds, for example a base image built here.
PULL ?= --pull

# Migrated lambdas (= directories with a pyproject in the lambdas/ workspace).
LAMBDAS := $(notdir $(patsubst %/,%,$(dir $(wildcard lambdas/*/pyproject.toml))))

# Image for a lambda: <registry>/lambda-<name>:v<version> (version from its pyproject).
# Read with `--no-project`: a plain `uv run` would first bring uv.lock and the venv up to
# date, and a lock file that is behind has to show (the image build stops on it), not be
# rewritten on the way to printing a name. With `--no-project`, uv runs the active venv's
# Python. `--python '>=3.11'` skips one older than 3.11, which has no `tomllib`.
# `$(shell)` hides a failed read, so an empty version stops make: the image isn't tagged `:v`.
lambda_version = $(shell uv run --no-project --python '>=3.11' python3 -c "import tomllib; print(tomllib.load(open('lambdas/$(1)/pyproject.toml','rb'))['project']['version'])")
lambda_image   = $(REGISTRY)/lambda-$(1):v$(or $(call lambda_version,$(1)),$(error cannot read the version of lambdas/$(1)))

define print_target
	@echo ""
	@if [ -t 1 ] && [ -n "$$TERM" ] && command -v tput >/dev/null 2>&1; then \
		printf '%s%s%s:%s\n' "$$(tput setaf 4)" "$$(tput bold)" "$@" "$$(tput sgr0)"; \
	else \
		printf '%s:\n' "$@"; \
	fi
endef

.DEFAULT_GOAL := help
.PHONY: help sync format format-check static-analysis type-check test lint check \
        build build-all publish publish-all image-name image-names clean \
        _require_lambda _require_lambda_selector \
        check-lambda-image-matches-registry \
        check-workflow-images-public check-workflow-images-published \
        check-lambda-images-used

# `make help` groups targets by `##@ section` banners and lists each `target: ## description`.
help:
	@echo "Usage: make <target> [LAMBDA=<name>] [REGISTRY=$(PUBLIC_REGISTRY)] [YES=1] [PULL=]"
	@awk 'BEGIN{FS=":.*## "} /^##@ /{printf "\n%s:\n",substr($$0,5)} /^[a-z][a-zA-Z0-9_-]*:.*## /{printf "  %-20s %s\n",$$1,$$2}' $(MAKEFILE_LIST)
	@echo ""
	@echo "lambdas:"
	@echo "$(LAMBDAS)" | fmt -w 76 | sed 's/^/  /'

##@ dev

sync: ## sync the dev env (uv sync --all-packages)
	uv sync --all-packages

format: ## ruff: apply the fixes, then format
	$(call print_target)
	uv run ruff check --fix --exit-zero .
	uv run ruff format .

format-check: ## ruff format --check
	$(call print_target)
	uv run ruff format --check .

static-analysis: ## ruff check
	$(call print_target)
	uv run ruff check .

type-check: ## mypy (src only)
	$(call print_target)
	uv run mypy lambdas/*/src packages/*/src

lint: format-check static-analysis type-check ## format-check + static-analysis + type-check
	@:

test: ## pytest (+ junit for CI)
	$(call print_target)
	uv run pytest --junitxml=automation-examples-tests-results.xml

check: lint test ## lint + test

##@ images

build: _require_lambda ## build one image (LAMBDA=<name>)
	docker build $(PULL) --build-arg LAMBDA_PACKAGE=$(LAMBDA) -t $(call lambda_image,$(LAMBDA)) .

publish: _require_lambda ## push one image (LAMBDA=<name>, optional YES=1)
	uv run python3 -m utils.manage_lambdas confirm-publish --registry "$(REGISTRY)" "$(LAMBDA)" $(if $(filter 1,$(YES)),--yes,)
	docker push $(call lambda_image,$(LAMBDA))

build-all: ## build every lambda
	@set -e; for l in $(LAMBDAS); do echo ">> build $$l"; $(MAKE) --no-print-directory build LAMBDA=$$l; done

publish-all: ## push every lambda (optional YES=1)
	uv run python3 -m utils.manage_lambdas confirm-publish --registry "$(REGISTRY)" all $(if $(filter 1,$(YES)),--yes,)
	@set -e; $(foreach lambda,$(LAMBDAS),echo ">> publish $(call lambda_image,$(lambda))"; docker push "$(call lambda_image,$(lambda))";)

image-name: _require_lambda ## print the resolved image:tag (LAMBDA=<name>)
	@echo $(call lambda_image,$(LAMBDA))

image-names: ## print all resolved images and tags
	@$(foreach lambda,$(LAMBDAS),echo $(call lambda_image,$(lambda));)

##@ validation

check-lambda-image-matches-registry: _require_lambda_selector ## compare local and published images (LAMBDA=<name>|all)
	uv run python3 -m utils.manage_lambdas check-image-matches-registry --registry "$(REGISTRY)" "$(LAMBDA)"

check-workflow-images-public: ## check that lambda images used in workflows use the public onedata registry
	uv run python3 -m utils.manage_workflows check-public "$(LAMBDA)"

check-workflow-images-published: ## check that lambda images used in workflows are published
	uv run python3 -m utils.manage_workflows check-published "$(LAMBDA)"

check-lambda-images-used: ## check that every current lambda image is used in at least one workflow
	uv run python3 -m utils.manage_workflows check-lambda-images-used "$(LAMBDA)"

##@ housekeeping

clean: ## remove tool caches + __pycache__
	rm -rf .ruff_cache .mypy_cache .pytest_cache
	@find . -name __pycache__ -type d -prune -exec rm -rf {} + 2>/dev/null || true

_require_lambda:
	@test -n "$(LAMBDA)" && test -d "lambdas/$(LAMBDA)" || { echo "error: set LAMBDA to one of: $(LAMBDAS)"; exit 1; }

_require_lambda_selector:
	@test -n "$(strip $(LAMBDA))" || { echo "error: set LAMBDA=<name> or LAMBDA=all"; exit 1; }
	@test "$(strip $(LAMBDA))" = "all" || test -d "lambdas/$(strip $(LAMBDA))" || { echo "error: set LAMBDA to one of: $(LAMBDAS), or use LAMBDA=all"; exit 1; }
