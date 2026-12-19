"""
Finding an organisation's directory from its code.

The awkward cases are London's. `LND` (the City's Common Council) is the
start of `LND-alder` (its Court of Aldermen), and the Greater London
Authority's code is the word `london`, which is also in the City's slug.
Each has at some point been handed another's directory, and had its
metadata overwritten with it.
"""

import json

import pytest

from lgsf.path_utils import _abs_path


@pytest.fixture
def scrapers(tmp_path):
    for name in [
        "KIR-kirklees",
        "LND-alder-city-of-london-alder",
        "LND-city-of-london",
        "GLA-greater-london",
        "london-london",
    ]:
        (tmp_path / name).mkdir()
    return tmp_path


@pytest.mark.parametrize(
    "code, directory, spelling",
    [
        ("KIR", "KIR-kirklees", "KIR"),
        ("kir", "KIR-kirklees", "KIR"),
        ("LND", "LND-city-of-london", "LND"),
        ("LND-alder", "LND-alder-city-of-london-alder", "LND-alder"),
        ("LND-ALDER", "LND-alder-city-of-london-alder", "LND-alder"),
        ("london", "london-london", "london"),
        ("LONDON", "london-london", "london"),
        ("GLA", "GLA-greater-london", "GLA"),
    ],
)
def test_a_code_finds_its_own_directory(scrapers, code, directory, spelling):
    assert _abs_path(scrapers, code) == (scrapers / directory, spelling)


def test_metadata_settles_which_directory_a_code_means(scrapers):
    """Even where the other directory has the shorter name."""
    (scrapers / "LND-city-of-london").rename(scrapers / "LND-the-city-of-london-corp")
    for name, identifier in [
        ("LND-the-city-of-london-corp", "LND"),
        ("LND-alder-city-of-london-alder", "LND-alder"),
    ]:
        (scrapers / name / "metadata.json").write_text(
            json.dumps({"everyelectiion_data": {"official_identifier": identifier}})
        )

    assert _abs_path(scrapers, "LND")[0].name == "LND-the-city-of-london-corp"


def test_a_directory_named_for_the_code_alone_wins(tmp_path):
    for name in ["LND", "LND-alder"]:
        (tmp_path / name).mkdir()

    assert _abs_path(tmp_path, "LND") == (tmp_path / "LND", "LND")
    assert _abs_path(tmp_path, "LND-alder") == (tmp_path / "LND-alder", "LND-alder")


def test_a_code_is_not_matched_to_a_slug_that_mentions_it(scrapers):
    (scrapers / "london-london").rmdir()

    with pytest.raises(FileNotFoundError):
        _abs_path(scrapers, "london")


def test_an_unknown_code_can_be_made_a_directory(tmp_path):
    assert _abs_path(tmp_path, "abc", mkdir=True) == (tmp_path / "ABC", "ABC")
    assert (tmp_path / "ABC").is_dir()
