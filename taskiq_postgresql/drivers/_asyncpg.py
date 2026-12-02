"""
The two asyncpg functions the adapter calls to reach a server.

``taskiq_postgresql.drivers._asyncpg_port`` makes its pool and its listener's
connection with ``create_pool`` and ``connect`` as found on this module when it
needs one, so a test that replaces them here replaces them for the adapter.
"""

from asyncpg import connect, create_pool

__all__ = ["connect", "create_pool"]
