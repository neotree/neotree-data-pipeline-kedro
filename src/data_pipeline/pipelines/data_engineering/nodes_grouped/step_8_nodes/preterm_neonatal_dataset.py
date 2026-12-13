import logging
import sys, os
sys.path.append(os.getcwd())
from conf.common.sql_functions import (
    inject_sql,
    inject_sql_procedure,
    get_table_column_names,
    first_column_values,
    table_exists,
)
from conf.common.format_error import formatError
from conf.base.catalog import cron_log_file, cron_time, env
from data_pipeline.pipelines.data_engineering.queries.create_preterm_neonatal_dataset_sql import (
    preterm_neonatal_dataset_query,
)
from data_pipeline.pipelines.data_engineering.queries.grant_usage_on_tables_sql import grant_usage_query


def create_preterm_neonatal_dataset(previous_output):
    """Rebuild derived.preterm_neonatal_dataset as a table.

    Runs last, after every node that alters derived.admissions / derived.discharges,
    so nothing depends on those tables while they are being updated. A failure here
    is logged but does not fail the pipeline: the previous copy of the table is kept.
    It still runs when the upstream merge node reports a failure.
    """
    try:
        if env == 'demo':
            return dict(status='Success', message="Skippable Task")

        if previous_output is None or previous_output.get('status') == 'Failed':
            # The dataset only needs derived.admissions / derived.discharges, which
            # are final once the clean-up step is done, so an upstream merge failure
            # must not stop it from being refreshed.
            logging.warning("Upstream merge did not succeed; building preterm neonatal dataset anyway")

        if not (table_exists('derived', 'admissions') and table_exists('derived', 'discharges')):
            logging.warning("Creating preterm neonatal dataset skipped: admissions/discharges not found")
            return dict(status='Skipped', message="Source tables missing")

        admission_columns = first_column_values(get_table_column_names('admissions', 'derived'))
        discharge_columns = first_column_values(get_table_column_names('discharges', 'derived'))

        inject_sql(
            preterm_neonatal_dataset_query(admission_columns, discharge_columns),
            "create-preterm-neonatal-dataset",
        )
        # GRANT ... ON ALL TABLES only covers tables that exist when it runs.
        inject_sql_procedure(grant_usage_query(), "grant-usage-preterm-neonatal-dataset")

        return dict(status='Success', message="Creating Preterm Neonatal Dataset Complete")

    except Exception as e:
        logging.error("!!! An error occured creating the preterm neonatal dataset: ")
        logging.error(formatError(e))
        with open(cron_log_file, "a+") as cron_log:
            cron_log.write(
                "StartTime: {0}   Instance: {1}   Status: Partial Success   Stage: Creating Preterm Neonatal Dataset \n".format(
                    cron_time, env
                )
            )
        return dict(status='Failed', message="Creating Preterm Neonatal Dataset Failed")
