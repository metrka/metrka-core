"""Record the series each dataset belongs to, as its Silver contract names it."""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "0002_dataset_series"
down_revision: str | Sequence[str] | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # One row per dataset: a contract names at most one series.
    op.execute(
        """
        CREATE TABLE catalog.dataset_series_memberships (
            dataset_id text NOT NULL,
            series_slug text NOT NULL,
            contract_hash text NOT NULL,
            created_at timestamp with time zone DEFAULT now() NOT NULL,
            updated_at timestamp with time zone DEFAULT now() NOT NULL,
            CONSTRAINT dataset_series_memberships_pkey PRIMARY KEY (dataset_id)
        )
        """
    )

    # Readers of the catalog list the datasets of one series.
    op.execute(
        """
        CREATE INDEX idx_dataset_series_memberships_series
            ON catalog.dataset_series_memberships USING btree (series_slug, dataset_id)
        """
    )

    op.execute(
        """
        GRANT SELECT, INSERT, DELETE, UPDATE
            ON TABLE catalog.dataset_series_memberships TO metrka_etl
        """
    )
    op.execute("GRANT SELECT ON TABLE catalog.dataset_series_memberships TO metrka_web")
    op.execute("GRANT SELECT ON TABLE catalog.dataset_series_memberships TO metrka_operator")


def downgrade() -> None:
    op.execute("DROP TABLE catalog.dataset_series_memberships")
