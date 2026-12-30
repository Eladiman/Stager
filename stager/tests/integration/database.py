"""The schema the integration tests use. Not the default name, so a forgotten setting makes a test fail."""
from stager.persistence.connection import server_settings

SCHEMA = "stager_test"
IN_SCHEMA = {"server_settings": server_settings(SCHEMA)}  # for asyncpg.connect and create_pool
