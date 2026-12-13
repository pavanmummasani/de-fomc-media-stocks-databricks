# 0003: Import project code from the pipeline root

**Status:** Accepted

**Context:** The template installs this project in the pipeline as an editable
package. On serverless compute the install succeeded, but the import failed
with `ModuleNotFoundError`.

**Decision:** Set the pipeline `root_path` to `src`. Databricks adds that
folder to the Python path, so the package imports without an install.

**Consequence:** The pipeline starts without building anything. A third-party
package would have to be listed under `environment.dependencies` in the
pipeline file.
