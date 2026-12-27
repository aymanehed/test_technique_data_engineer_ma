import logging

import pytest

from common import get_spark

# sinon py4j affiche une erreur de log quand pytest se ferme
logging.getLogger("py4j").setLevel(logging.WARNING)


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests")
    yield session
    session.stop()
