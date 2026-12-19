from __future__ import annotations

import json
from importlib import import_module
from importlib.machinery import SourceFileLoader
from pathlib import Path
from typing import Tuple

from lgsf.conf import settings


def _claimed_code(directory: Path) -> str | None:
    """The organisation a scraper directory says it is for, if it says."""
    try:
        with (directory / "metadata.json").open() as f:
            return json.load(f)["everyelectiion_data"]["official_identifier"]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _abs_path(base_dir, code, mkdir=False) -> Tuple[Path, str]:
    """
    Find the directory for an organisation code, and the code as the
    directory spells it.

    Directories can be scrapers or data, both are in the same format:
    `[org code]-[org slug]`, or the bare `[org code]`. The code is matched
    whatever its case, since not every organisation has a three letter
    upper case one: the Greater London Authority's is `london`.

    A code can itself contain a hyphen, and so be the start of another's
    directory: `LND` is the City of London's Common Council and `LND-alder`
    its Court of Aldermen, in `LND-city-of-london` and
    `LND-alder-city-of-london-alder`. When more than one directory could be
    meant, the one named exactly for the code wins, then the one whose
    metadata.json names the code, then the shortest name. A code is never
    matched to a directory that merely mentions it somewhere in its slug.

    Raises:
        FileNotFoundError: If no matching directory is found.
    """
    abs_path = Path(base_dir).expanduser().resolve()
    wanted = code.lower()

    candidates = []
    if abs_path.is_dir():
        for directory in abs_path.iterdir():
            name = directory.name.lower()
            if name == wanted:
                return directory, directory.name
            if name.startswith(f"{wanted}-"):
                candidates.append(directory)

    if len(candidates) > 1:
        claimed = [
            directory
            for directory in candidates
            if (_claimed_code(directory) or "").lower() == wanted
        ]
        if len(claimed) == 1:
            candidates = claimed
    if candidates:
        directory = min(candidates, key=lambda d: (len(d.name), d.name))
        return directory, directory.name[: len(code)]

    code = code.upper()
    if mkdir:
        new_dir = abs_path / code
        new_dir.mkdir(exist_ok=True)
        return new_dir, code
    raise FileNotFoundError(f"No file for code {code} at path {abs_path}")


def scraper_abs_path(code=None) -> Path:
    return _abs_path(settings.SCRAPER_DIR_NAME, code)[0]


def data_abs_path(code: str, mkdir=False):
    return _abs_path(settings.DATA_DIR_NAME, code, mkdir=mkdir)[0]


def create_org_package(name) -> Path:
    path = settings.BASE_PATH / settings.SCRAPER_DIR_NAME / name
    path.mkdir(exist_ok=True)
    return path


def load_scraper(code, command):
    from lgsf.scrapers import ScraperBase

    path = scraper_abs_path(code) / f"{command}.py"
    if not path.exists():
        return False
    scraper_module = SourceFileLoader("module.name", str(path)).load_module()
    scraper_class = scraper_module.Scraper
    if not issubclass(scraper_class, ScraperBase):
        raise ValueError(
            f"Scraper at {path} must be a subclass of lgsf.scrapers.BaseScraper"
        )
    return scraper_class


def load_council_info(code):
    path = scraper_abs_path(code) / "metadata.json"
    if path.exists():
        with path.open() as f:
            return json.loads(f.read())
    return None


def load_command_module(module_name):
    return import_module(f"{module_name}.{settings.COMMAND_FILE_NAME}")


def load_command(module_name):
    module = load_command_module(module_name)
    if hasattr(module, "Command"):
        return module.Command
    raise ValueError(f"{module_name} doesn't contain a class")
