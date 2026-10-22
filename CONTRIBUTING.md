# Contributing to automation-examples

How to add or change a lambda or a workflow here. To use them, start from the
[README](README.md).

## Setup

Clone the repo, or your fork of it when you plan a pull request (see
[Submitting a change](#submitting-a-change)). You need:

- [uv](https://docs.astral.sh/uv/), which fetches Python 3.12 or newer when
  you have none;
- the `libmagic` library, which the tests of one lambda load;
- Docker 23 or newer, to build images.

```bash
make sync     # one .venv with every lambda and package, editable
make check    # lint (ruff, mypy) and the tests of the whole workspace
```

`make format` applies the formatter and the autofixes, `make test` runs the
tests alone, and `make help` lists every target and the names of the lambdas.

## What's in the repo

The repo is one uv workspace, the layout that
[Shared code in a uv workspace](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/shared-code-uv-workspace.md)
explains:

| Path | Holds |
|---|---|
| `pyproject.toml` | the workspace's root: its members, and the development tools with their configuration, shared by every member |
| `uv.lock` | one lock file for all the members |
| `Dockerfile` | the [template of the base image](https://github.com/onedata/lambda-base/blob/develop/templates/Dockerfile), unchanged; it builds any of the lambdas |
| `lambdas/<name>/` | one lambda, a member of the workspace |
| `packages/<name>/` | a library that several lambdas share, a member too |
| `workflows/` | the dumps of the workflow schemas, some with sample inputs next to them |
| `utils/` | the scripts behind the Makefile's targets for images and workflows, with their tests |

## The path of a change

The lambdas and the workflows here are Onedata's, and so are their images:
the maintainers publish the images. A change to a lambda goes this way,
whoever makes it:

1. **Change the lambda and bump its `version`** in
   `lambdas/<name>/pyproject.toml`. The image's tag follows the version, so
   the change can't overwrite an image that is published.
2. **Run `uv lock` and `make check`,** and commit `uv.lock` with the change.
   The lock file records every member's version and dependencies, and the
   image build stops on a lock file that is behind.
3. **Build the image and try it in a deployment.** Push it to a registry that
   the deployment pulls from (see [Images](#images)). In an inventory that
   holds the lambda, add a revision of the lambda that names your image, and
   select that revision in the task of a workflow that runs it. A dump with
   an edited `dockerImage` doesn't do it when the inventory holds the lambda
   that the dump was made from, or when you may manage that lambda in any
   inventory: Onezone then uses that lambda, and ignores the edit without an
   error. It does where the dump's lambdas are new, such as in another
   Onezone.
4. **Bring the dumps up to date** (see [Dumps](#dumps)): the lambda's own and
   every workflow's that runs it name the image under its new tag,
   `onedata/lambda-<name>:v<version>`, and hold whatever you changed in the
   schema.
5. **A maintainer publishes the image** and runs the checks of
   [Before the merge](#before-the-merge).

## Adding a lambda

A lambda is a directory `lambdas/<name>/`; the workspace takes in every
directory there. The quickest start is a copy of the closest lambda: the
[README](README.md#lambdas) says which one shows what.

| The lambda has | With |
|---|---|
| a name | `-mounted` at its end when it reads files under a mounted Oneclient, `-rest` when it reaches them over REST |
| `pyproject.toml` | what [step 2 of Single-lambda repo](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/single-lambda-repo.md#2-declare-the-lambda-in-pyprojecttoml) asks, and two rules of this repo: the project's `name` is the directory's name, and the `version` is a whole number, such as `4`, or `4-dev1` while the lambda is in development |
| `src/<package>/handler.py` | the handler |
| `<name>.json` | the dump of the lambda's schema; see [Dumps](#dumps) |
| `tests/` | at least `test_handler.py`; see [Tests](#tests) |
| a workflow that runs it | its dump under `workflows/`, and a row in the [README](README.md#workflows); the checks before a merge refuse a lambda that no workflow uses |

What goes into a shared package under `packages/`, and what stays in the
lambda, is settled in
[What to share, and what to keep in the lambda](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/shared-code-uv-workspace.md#what-to-share-and-what-to-keep-in-the-lambda).
A new package also needs its line under `[tool.uv.sources]` in the root
`pyproject.toml`.

## Dumps

A dump is the JSON file that the GUI of an automation inventory downloads for
a lambda or for a workflow. Dumps are made there: create or change the lambda
or the workflow in an inventory of a deployment, and download the file.

- **A dump stays what an inventory writes.** The file can be edited by hand,
  for example to name another image. Onedata's
  [acceptance tests](https://github.com/onedata/onedata-acceptance), which
  carry this repo as a submodule, load every lambda's dump into an inventory,
  download it again, and require the two to hold the same JSON, apart from
  `originalAtmLambdaId`.
- **A lambda's schema is kept in more than one file.** A workflow's dump
  carries a copy of each lambda it runs, next to the lambda's own
  `<name>.json`, and no check compares them. A change of the schema goes into
  all of them, unless a workflow differs on purpose, as the ones that run
  `echo` do in its data types.
- **A dump on `develop` names published images.** The image of a lambda is
  the `dockerImage` of its schema. While you try a change it names your
  image; in what you submit it names `onedata/lambda-<name>:v<version>`.
- **A workflow's dump has its place under `workflows/`.** It's
  `workflows/<name>.json`, or `workflows/<name>/<name>.json` with its sample
  inputs next to it. A new one gets a row in the
  [README](README.md#workflows).

## Tests

A lambda's tests are in `lambdas/<name>/tests/`: `test_handler.py` holds the
unit tests of its own logic, and `test_runtime.py` the tests through the
SDK's runtime. The two kinds, and how to write them, are in
[Testing a lambda](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/testing-a-lambda.md).
What this repo adds:

- **Every lambda has `test_handler.py`.** It covers the results and the
  failures: validation, per-job exceptions, and the side effects, such as
  created files, extended attributes, REST calls, log entries, and streamed
  items.
- **`test_runtime.py` is there when it checks what a unit test can't.**
  That's the response, what the streams received, and the files that the
  lambda wrote. For a small lambda that only transforms its input, the same
  assertions through `run_local` add little. The split between the two files
  is a guideline, not a strict rule.
- **A runtime test replaces only what's outside the lambda.** That's a REST
  service, the extended attributes, or a native client such as XRootD's. The
  handler and the SDK run unchanged.
- **Tests are deterministic.** They use no external network, no real
  provider, no wall-clock time, and no file of the host: a REST service is a
  local mock, and the files of a mount are files under `tmp_path`.

The tests of the scripts in `utils/` are in `utils/tests/`, and `make test`
runs them with the rest.

## Images

```bash
make build LAMBDA=calculate-checksum-mounted      # build the lambda's image
make publish LAMBDA=calculate-checksum-mounted    # push it
make build-all                                    # build every lambda
make publish-all REGISTRY=onedata                 # push every lambda to Docker Hub
```

- **Name** — `<registry>/lambda-<name>:v<version>`;
  `make image-name LAMBDA=<name>` prints it.
- **Version** — the `version` in the lambda's `pyproject.toml`.
- **Registry** — `docker.onedata.org`, the team's private one, by default.
  `REGISTRY=onedata` names Onedata's organization on Docker Hub, where the
  published images are. From outside the team, pass a registry that you can
  push to and that your deployment pulls from.
- **Content** — that lambda's dependencies alone: `make build` passes the
  lambda's name to the build as `LAMBDA_PACKAGE`.
- **Base image** — pulled before every build, because its tag, `v3`, moves.
  `PULL=` builds on the copy that the machine holds.

`make publish` asks before it pushes a tag that the registry holds; `YES=1`
answers for you.

## Before the merge

A maintainer builds the image of each changed lambda with `REGISTRY=onedata`,
publishes it, and checks:

- [ ] every dump names its images on Docker Hub, under `onedata/`
  (`make check-workflow-images-public`)
- [ ] every image that a dump names exists there under its tag
  (`make check-workflow-images-published`)
- [ ] the image that was built is the one that the registry holds under the tag
  (`make check-lambda-image-matches-registry LAMBDA=<name> REGISTRY=onedata`)
- [ ] every lambda's image, under the lambda's current version, is named by a
  workflow (`make check-lambda-images-used`); a bumped version that the dumps
  didn't follow fails here

## Submitting a change

The repo is developed in Onedata's internal repository, which GitHub mirrors.
A change from outside the team comes through GitHub:

1. Fork the [repo](https://github.com/onedata/automation-examples) and create
   a branch from `develop`.
2. Make your change, up to step 4 of [the path of a change](#the-path-of-a-change), and run
   `make check`.
3. Open a pull request against `develop`.

A maintainer reviews the pull request, publishes the images that it changes,
and merges it on GitHub.

## Reporting issues

Open an
[issue on GitHub](https://github.com/onedata/automation-examples/issues) with
what you were doing, what happened instead, the steps to reproduce it, and the
lambda or the workflow it concerns.

## License

By contributing you agree that your contributions are licensed under the
[MIT license](LICENSE.txt).
