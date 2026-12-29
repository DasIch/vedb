import pytest

from servers import servers


def pytest_addoption(parser):
    parser.addoption("--seed", type=int, help="Replay one generated database workload")


def pytest_generate_tests(metafunc):
    marker = metafunc.definition.get_closest_marker("seeds")
    if marker:
        seed = metafunc.config.getoption("--seed")
        metafunc.parametrize("seed", marker.args if seed is None else [seed])


@pytest.fixture
def targets():
    with servers() as pair:
        yield pair


@pytest.fixture(scope="module")
def shared_targets():
    """Only for read-only queries or workloads with independent table names."""
    with servers() as pair:
        yield pair


@pytest.fixture(params=[False, True], ids=["simple", "extended"])
def extended(request):
    return request.param
