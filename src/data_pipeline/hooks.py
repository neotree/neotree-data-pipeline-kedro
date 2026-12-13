"""Project hooks."""
from typing import Iterable

from kedro.config import ConfigLoader
from kedro.framework.hooks import hook_impl
from kedro.io import DataCatalog



class ProjectHooks:
    @hook_impl
    def register_pipelines(self):
        """Register the project's pipeline.

        Returns:
            A mapping from a pipeline name to a ``Pipeline`` object.

        """
        from data_pipeline.pipelines import data_engineering as de

        data_engineering_pipeline = de.create_pipeline();

        return {
            "de": data_engineering_pipeline,
            "__default__": data_engineering_pipeline
        }

    @hook_impl
    def after_pipeline_run(self):
        """Log the biggest time sinks of the run (see conf/common/query_profiler.py)."""
        from conf.common.query_profiler import profiler
        profiler.log_summary()

    @hook_impl
    def register_config_loader(self, conf_paths: Iterable[str]):
        return ConfigLoader(conf_paths)
  
    @hook_impl
    def register_catalog(self,catalog):
        return DataCatalog.from_config(
            catalog
        )
