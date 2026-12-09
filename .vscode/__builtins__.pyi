# Lets VS Code / Pylance know about the globals Databricks injects into notebooks and pipelines.
from databricks.sdk.runtime import *  # noqa: F401,F403
