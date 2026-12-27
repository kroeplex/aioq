import aioq
import importlib.metadata
import pathlib


def test_package() -> None:
    assert importlib.metadata.version('aioq')
    assert (pathlib.Path(aioq.__file__).parent / 'py.typed').is_file()
