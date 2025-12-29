"""Add export_jobs table

Revision ID: 0014_add_export_jobs_table
Revises: 0013_add_webhook_deadletter_replay_fields
Create Date: 2025-12-29 00:00:00.000000
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy import Column, Integer, String, DateTime, JSON, Text
import datetime

# revision identifiers, used by Alembic.
revision = '0014_add_export_jobs_table'
down_revision = '0013_add_webhook_deadletter_replay_fields'
branch_labels = None
depends_on = None


def upgrade():
    conn = op.get_bind()
    # create table if it does not exist (idempotent-ish)
    try:
        op.create_table(
            'export_jobs',
            sa.Column('id', sa.Integer(), primary_key=True),
            sa.Column('org_id', sa.Integer(), nullable=False),
            sa.Column('created_by', sa.Integer(), nullable=True),
            sa.Column('format', sa.String(), nullable=False, server_default='csv'),
            sa.Column('params', sa.JSON(), nullable=True),
            sa.Column('status', sa.String(), nullable=False, server_default='pending'),
            sa.Column('file_name', sa.String(), nullable=True),
            sa.Column('file_path', sa.String(), nullable=True),
            sa.Column('content_type', sa.String(), nullable=True),
            sa.Column('error', sa.Text(), nullable=True),
            sa.Column('created_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        )
    except Exception:
        # table likely exists
        pass


def downgrade():
    try:
        op.drop_table('export_jobs')
    except Exception:
        pass
