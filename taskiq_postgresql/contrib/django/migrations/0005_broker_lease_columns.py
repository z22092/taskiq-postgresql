"""Step 3 of the broker table: its ``attempts``, ``lease_token`` and ``dead_at``."""

from django.db import migrations

from taskiq_postgresql.contrib.django.operations import RunTaskiqStep


class Migration(migrations.Migration):
    """
    Add the lease columns to the broker tables.

    At-least-once delivery (ADR 0009) counts claims in ``attempts``, holds a
    lease in ``lease_token`` and marks a dead letter in ``dead_at``. Rows
    written before the migration get no claim and no lease. The step changes
    the catalog only: it rewrites no row. Only the broker tables are touched.
    """

    dependencies = (("taskiq_postgresql", "0004_results_updated_at"),)
    operations = (RunTaskiqStep(3, kind="broker"),)
