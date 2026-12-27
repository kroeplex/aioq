import aioq
import importlib.metadata
import pathlib
import subprocess
import sys


def test_package() -> None:
    assert importlib.metadata.version('aioq')
    assert (pathlib.Path(aioq.__file__).parent / 'py.typed').is_file()


def test_package__all() -> None:
    assert aioq.__all__ == sorted(aioq.__all__)
    assert all(hasattr(aioq, x) for x in aioq.__all__)


def test_package__core_needs_only_pydantic() -> None:
    """Drivers' libraries are extras, so importing aioq cannot need them."""
    code = 'import aioq, sys; print(*{x.partition(".")[0] for x in sys.modules})'
    result = subprocess.run(
        [sys.executable, '-c', code], capture_output=True, check=True, text=True
    )
    assert not {'cryptography', 'fastapi', 'google', 'httpx', 'starlette'} & set(
        result.stdout.split()
    )
