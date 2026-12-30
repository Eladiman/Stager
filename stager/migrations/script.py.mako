"""${message}"""
from alembic import op

revision = ${repr(up_revision).replace("'", '"')}
down_revision = ${repr(down_revision).replace("'", '"')}


# Old pods keep running while this is applied: only add things, and remove them in a later release.
def upgrade() -> None:
    op.execute("""
""")


def downgrade() -> None:
    op.execute("""
""")
