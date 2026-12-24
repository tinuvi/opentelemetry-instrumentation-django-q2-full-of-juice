"""Only for pytest, which runs the tests of the mutants. See `scripts/mutate.sh`."""

import os

import pytest


@pytest.fixture(scope="session")
def django_db_modify_db_settings():
    # Mutants are tested at the same time: a database for each process.
    from django.db import connections

    for alias in connections:
        connections[alias].settings_dict["TEST"]["NAME"] = f"test_{alias}_{os.uname().nodename}_{os.getpid()}"
