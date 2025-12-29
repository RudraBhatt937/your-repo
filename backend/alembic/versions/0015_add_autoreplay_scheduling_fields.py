"""add scheduling fields for auto-replay of webhook dead letters

Revision ID: 0015_add_autoreplay_scheduling_fields
Revises: 0014_add_export_jobs_table
Create Date: 2025-12-29 00:00:00.000000

"""
from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = '0015_add_autoreplay_scheduling_fields'
down_revision = '0014_add_export_jobs_table'
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    inspector = sa.inspect(bind)

    if 'webhook_dead_letters' in inspector.get_table_names():
        existing_cols = [c['name'] for c in inspector.get_columns('webhook_dead_letters')]
        
        if 'auto_replay_enabled' not in existing_cols:
            op.add_column(
                'webhook_dead_letters',
                sa.Column('auto_replay_enabled', sa.Boolean(), nullable=False, server_default=sa.text('0'))
            )
        else:
            print('Column auto_replay_enabled already present; skipping')
        
        if 'auto_replay_scheduled_at' not in existing_cols:
            op.add_column(
                'webhook_dead_letters',
                sa.Column('auto_replay_scheduled_at', sa.DateTime(timezone=True), nullable=True)
            )
        else:
            print('Column auto_replay_scheduled_at already present; skipping')
        
        if 'auto_replay_max_attempts' not in existing_cols:
            op.add_column(
                'webhook_dead_letters',
                sa.Column('auto_replay_max_attempts', sa.Integer(), nullable=False, server_default=sa.text('3'))
            )
        else:
            print('Column auto_replay_max_attempts already present; skipping')
        
        if 'auto_replay_delay_seconds' not in existing_cols:
            op.add_column(
                'webhook_dead_letters',
                sa.Column('auto_replay_delay_seconds', sa.Integer(), nullable=False, server_default=sa.text('300'))
            )
        else:
            print('Column auto_replay_delay_seconds already present; skipping')
    else:
        print('Skipping adding autoreplay fields: webhook_dead_letters table not present in DB')


def downgrade():
    bind = op.get_bind()
    inspector = sa.inspect(bind)

    if 'webhook_dead_letters' in inspector.get_table_names():
        existing_cols = [c['name'] for c in inspector.get_columns('webhook_dead_letters')]
        
        if 'auto_replay_delay_seconds' in existing_cols:
            op.drop_column('webhook_dead_letters', 'auto_replay_delay_seconds')
        
        if 'auto_replay_max_attempts' in existing_cols:
            op.drop_column('webhook_dead_letters', 'auto_replay_max_attempts')
        
        if 'auto_replay_scheduled_at' in existing_cols:
            op.drop_column('webhook_dead_letters', 'auto_replay_scheduled_at')
        
        if 'auto_replay_enabled' in existing_cols:
            op.drop_column('webhook_dead_letters', 'auto_replay_enabled')
