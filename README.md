# Automation examples

Example
[automation lambdas](https://onedata.org/docs/stable/glossary/#lambda-workflows)
and [workflows](https://onedata.org/docs/stable/glossary/#workflow) for
[Onedata](https://onedata.org). A workflow here is a schema dump: the JSON
file that an automation inventory downloads, and that another inventory loads
unchanged. A lambda here is a whole project to learn from or to copy: a
handler written with the
[lambda SDK](https://github.com/onedata/onedata-lambda-sdk), its schema, and
its tests. Onedata's glossary calls the lambda the definition
alone, which this repo keeps as the schema.

## Workflows

To use a workflow, download its JSON file and load it into an automation
inventory with the *Upload (json)* action of the inventory's workflows tab.
The dump carries the schemas of its lambdas and names their images on Docker
Hub, as `onedata/lambda-<name>`: there is nothing to build, and your
deployment pulls the images from there. Some workflows come with sample
inputs to run them on.

| Workflow | Does | Sample inputs |
|---|---|---|
| [`annotate-images`](workflows/annotate-images/annotate-images.json) | scans a file tree and, for each image, sets its main characteristics as extended attributes: width, height, orientation, and the average and the dominant color | [images](workflows/annotate-images) |
| [`bagit-uploader`](workflows/bagit-uploader/bagit-uploader.json) | ingests a BagIt archive into Onedata: unpacks its files or fetches them from remote locations, and creates a Onedata archive | [BagIt archives](workflows/bagit-uploader) |
| [`calculate-checksums-mounted`](workflows/calculate-checksums-mounted.json) | calculates the MD5 and the SHA-256 checksum of each file of a file tree, read under a mounted Oneclient, and stores each as an extended attribute of the file | — |
| [`calculate-checksums-rest`](workflows/calculate-checksums-rest.json) | the same over Oneprovider's REST API; the pair shows the two ways a lambda reaches a file, compared in [Choose mounted or REST](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/file-access.md#choose-mounted-or-rest) | — |
| [`demo`](workflows/demo.json) | returns a greeting for each file of a file tree | — |
| [`detect-file-formats`](workflows/detect-file-formats/detect-file-formats.json) | detects the format of each file of a file tree from its content, and stores it in the file's extended attributes `format.*` | [scripts](workflows/detect-file-formats) |
| [`detect-file-mime-formats`](workflows/detect-file-mime-formats/detect-file-mime-formats.json) | detects the MIME type of each file of a file tree from its name, and stores it as the file's extended attribute `format.mime-type` | [an image and a script](workflows/detect-file-mime-formats) |
| [`download-files`](workflows/download-files/download-files.json) | reads fetch files, whose lines are `<url> <size> <path>`, downloads the files they list over HTTP or XRootD into a directory, and stores the MD5 checksum of each as its extended attribute | [fetch files](workflows/download-files) |
| [`echo`](workflows/echo.json) | returns its input; it can also wait, fail, or stream, to exercise the automation engine | — |
| [`initialize-eureka3D-project`](workflows/initialize-eureka3D-project.json) | creates a predefined directory structure for a new EUreka3D project, and sets the access rights of chosen groups | — |
| [`substitute-placeholders-example`](workflows/substitute-placeholders-example.json) | fills the placeholders of the template `Welcome $name!` from a mapping of names to values | — |

## Lambdas

Each directory under [`lambdas/`](lambdas) is one lambda: its handler, the
dump of its schema (`<name>.json`), and its tests. Most are the steps of the
workflows above. The table picks the ones that show one thing each:

| To see | Look at | Explained in |
|---|---|---|
| the smallest lambda | [`demo`](lambdas/demo) | [Writing a handler](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/writing-a-handler.md) |
| a handler that takes the whole batch of jobs | [`echo`](lambdas/echo) | [Choose a shape: per-job or batch](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/writing-a-handler.md#choose-a-shape-per-job-or-batch) |
| a file read under a mounted Oneclient | [`calculate-checksum-mounted`](lambdas/calculate-checksum-mounted) | [Read files under the mount](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/file-access.md#read-files-under-the-mount) |
| a file read over Oneprovider's REST API | [`calculate-checksum-rest`](lambdas/calculate-checksum-rest) | [Read files over REST](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/file-access.md#read-files-over-rest) |
| statistics and log entries sent while a job runs | [`download-file-mounted`](lambdas/download-file-mounted) | [Streaming logs and stats](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/streaming-logs-and-stats.md) |
| an OS package that the image needs | [`detect-file-format-mounted`](lambdas/detect-file-format-mounted) | [step 6 of Single-lambda repo](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/single-lambda-repo.md#6-add-the-dockerfile) |
| code that several lambdas share | [`packages/checksum`](packages/checksum), which five lambdas use | [Shared code in a uv workspace](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/shared-code-uv-workspace.md) |

A lambda's directory doesn't build alone: the `Dockerfile` and the lock file
are in the repo's root, which holds all the lambdas as one uv
workspace, and some lambdas use a package from `packages/`.

- **To run an example unchanged,** clone the repo and build the image
  with its Makefile; see [Setup](CONTRIBUTING.md#setup) and
  [Images](CONTRIBUTING.md#images).
- **For a lambda of your own,** start a repo with
  [Single-lambda repo](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/guides/single-lambda-repo.md),
  which goes from an empty directory to a built image, and take the handler,
  the schema, and the tests from the closest example.

## Documentation

How to write, build, and test a lambda is in the
[SDK's docs](https://github.com/onedata/onedata-lambda-sdk/blob/develop/docs/_overview.md).

To add or change a lambda or a workflow here, see
[CONTRIBUTING](CONTRIBUTING.md).

## Compatibility

| The examples work with | Version |
|---|---|
| Oneprovider | the one that the [SDK](https://github.com/onedata/onedata-lambda-sdk/blob/develop/README.md#compatibility) works with |
| lambda SDK | `onedata-lambda-sdk` 1.0 or newer |
| [base image](https://github.com/onedata/lambda-base) | `onedata/lambda-base-slim:v3` |
| Python | 3.12 or newer |

## License

MIT; see [LICENSE.txt](LICENSE.txt).
