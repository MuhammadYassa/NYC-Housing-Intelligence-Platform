"""Create HPD violations.

Revision ID: 8c2f4a6d9e10
Revises: eb3717d79960
Create Date: 2026-12-02

"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "8c2f4a6d9e10"
down_revision: Union[str, Sequence[str], None] = "eb3717d79960"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "import_runs",
        sa.Column("watermark", sa.DateTime(timezone=True), nullable=True),
        schema="etl",
    )

    op.create_table(
        "hpd_violations",
        sa.Column("violation_id", sa.Text(), nullable=True),
        sa.Column("building_id", sa.Text(), nullable=True),
        sa.Column("borough_code", sa.Text(), nullable=True),
        sa.Column("house_number", sa.Text(), nullable=True),
        sa.Column("street_name", sa.Text(), nullable=True),
        sa.Column("zip_code", sa.Text(), nullable=True),
        sa.Column("tax_block", sa.Text(), nullable=True),
        sa.Column("tax_lot", sa.Text(), nullable=True),
        sa.Column("violation_class", sa.Text(), nullable=True),
        sa.Column("inspection_date", sa.Text(), nullable=True),
        sa.Column("approved_date", sa.Text(), nullable=True),
        sa.Column("original_certify_by_date", sa.Text(), nullable=True),
        sa.Column("original_correct_by_date", sa.Text(), nullable=True),
        sa.Column("new_certify_by_date", sa.Text(), nullable=True),
        sa.Column("new_correct_by_date", sa.Text(), nullable=True),
        sa.Column("certified_date", sa.Text(), nullable=True),
        sa.Column("order_number", sa.Text(), nullable=True),
        sa.Column("nov_id", sa.Text(), nullable=True),
        sa.Column("nov_description", sa.Text(), nullable=True),
        sa.Column("nov_issued_date", sa.Text(), nullable=True),
        sa.Column("current_status", sa.Text(), nullable=True),
        sa.Column("current_status_date", sa.Text(), nullable=True),
        sa.Column("violation_status", sa.Text(), nullable=True),
        sa.Column("rent_impairing", sa.Text(), nullable=True),
        sa.Column("bin", sa.Text(), nullable=True),
        sa.Column("bbl", sa.Text(), nullable=True),
        sa.Column("source_updated_at", sa.Text(), nullable=True),
        prefixes=["UNLOGGED"],
        schema="staging",
    )

    op.create_table(
        "hpd_violations",
        sa.Column("violation_id", sa.BigInteger(), nullable=False, autoincrement=False),
        sa.Column("building_id", sa.BigInteger(), nullable=True),
        sa.Column("borough_code", sa.SmallInteger(), nullable=True),
        sa.Column("house_number", sa.Text(), nullable=True),
        sa.Column("street_name", sa.Text(), nullable=True),
        sa.Column("zip_code", sa.Text(), nullable=True),
        sa.Column("tax_block", sa.Integer(), nullable=True),
        sa.Column("tax_lot", sa.Integer(), nullable=True),
        sa.Column("violation_class", sa.Text(), nullable=True),
        sa.Column("inspection_date", sa.Date(), nullable=True),
        sa.Column("approved_date", sa.Date(), nullable=True),
        sa.Column("original_certify_by_date", sa.Date(), nullable=True),
        sa.Column("original_correct_by_date", sa.Date(), nullable=True),
        sa.Column("new_certify_by_date", sa.Date(), nullable=True),
        sa.Column("new_correct_by_date", sa.Date(), nullable=True),
        sa.Column("certified_date", sa.Date(), nullable=True),
        sa.Column("order_number", sa.Text(), nullable=True),
        sa.Column("nov_id", sa.BigInteger(), nullable=True),
        sa.Column("nov_description", sa.Text(), nullable=True),
        sa.Column("nov_issued_date", sa.Date(), nullable=True),
        sa.Column("current_status", sa.Text(), nullable=True),
        sa.Column("current_status_date", sa.Date(), nullable=True),
        sa.Column("violation_status", sa.Text(), nullable=True),
        sa.Column("rent_impairing", sa.Boolean(), nullable=True),
        sa.Column("bin", sa.Text(), nullable=True),
        sa.Column("bbl", sa.Text(), nullable=True),
        sa.Column("source_updated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "ingested_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "source_import_run_id",
            sa.BigInteger(),
            sa.ForeignKey(
                "etl.import_runs.id",
                name="fk_hpd_violations_source_import_run_id",
                ondelete="RESTRICT",
            ),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("violation_id", name="pk_hpd_violations"),
        sa.CheckConstraint(
            "violation_id > 0", name="ck_hpd_violations_violation_id_positive"
        ),
        sa.CheckConstraint(
            "building_id IS NULL OR building_id > 0",
            name="ck_hpd_violations_building_id_positive",
        ),
        sa.CheckConstraint(
            "nov_id IS NULL OR nov_id > 0", name="ck_hpd_violations_nov_id_positive"
        ),
        sa.CheckConstraint(
            "borough_code IS NULL OR borough_code BETWEEN 1 AND 5",
            name="ck_hpd_violations_borough_code",
        ),
        sa.CheckConstraint(
            "tax_block IS NULL OR tax_block BETWEEN 1 AND 99999",
            name="ck_hpd_violations_tax_block_range",
        ),
        sa.CheckConstraint(
            "tax_lot IS NULL OR tax_lot BETWEEN 1 AND 9999",
            name="ck_hpd_violations_tax_lot_range",
        ),
        sa.CheckConstraint(
            "bbl IS NULL OR bbl ~ '^[1-5][0-9]{9}$'",
            name="ck_hpd_violations_bbl_format",
        ),
        sa.CheckConstraint(
            "bin IS NULL OR bin ~ '^[1-5][0-9]{6}$'",
            name="ck_hpd_violations_bin_format",
        ),
        schema="silver",
    )

    op.create_index(
        "ix_hpd_violations_bbl",
        "hpd_violations",
        ["bbl"],
        unique=False,
        schema="silver",
    )
    op.create_index(
        "ix_hpd_violations_bin",
        "hpd_violations",
        ["bin"],
        unique=False,
        schema="silver",
    )
    op.create_index(
        "ix_hpd_violations_source_import_run_id",
        "hpd_violations",
        ["source_import_run_id"],
        unique=False,
        schema="silver",
    )


def downgrade() -> None:
    op.drop_index(
        "ix_hpd_violations_source_import_run_id",
        table_name="hpd_violations",
        schema="silver",
    )
    op.drop_index(
        "ix_hpd_violations_bin",
        table_name="hpd_violations",
        schema="silver",
    )
    op.drop_index(
        "ix_hpd_violations_bbl",
        table_name="hpd_violations",
        schema="silver",
    )
    op.drop_table("hpd_violations", schema="silver")
    op.drop_table("hpd_violations", schema="staging")
    op.drop_column("import_runs", "watermark", schema="etl")
