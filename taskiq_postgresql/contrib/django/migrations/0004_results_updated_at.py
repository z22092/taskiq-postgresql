"""Step 3 of the result backend table: its ``updated_at`` column and index."""

from django.db import migrations

from taskiq_postgresql.contrib.django.operations import RunTaskiqStep


class Migration(migrations.Migration):
    """
    Add ``updated_at`` and its index to the result tables.

    ``result_ttl`` measures the time since the last write of a row, which this
    column holds. Rows written before the migration count from the time it
    ran. Only the result backend tables are touched.
    """

    dependencies = (("taskiq_postgresql", "0003_results_progress"),)
    operations = (RunTaskiqStep(3, kind="result_backend"),)
