"""
Check a set of scraped councillors against the seats a council has.

EveryElection knows each council's wards or divisions and how many
councillors each elects, and `manage.py metadata update` records that in
the council's metadata.json. Comparing a scrape with it says more than a
bare count does: a scraper pointed at the wrong council, one that read
half a page, and one that picked up former councillors all return
"plenty of councillors".

A difference is not always a fault. Seats fall vacant, elected mayors
are listed beside councillors, and councils write ward names their own
way. So the check sorts what it finds into `problems`, which mean the
scrape should not be trusted until someone has looked, and `to_explain`,
which are probably innocent but want a reason.
"""

import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Iterable, Optional

#: Below this share of the council's seats, or above the upper share, the
#: count alone says the scrape is wrong. Real councils sit between 94% and
#: 103%: a few vacancies below, a mayor or two above.
MINIMUM_SHARE_OF_SEATS = 0.8
MAXIMUM_SHARE_OF_SEATS = 1.2

_NOISE_WORDS = re.compile(r"\b(ward|division|electoral|area|dea|and|the)\b")


def normalise_division_name(name: Optional[str]) -> str:
    """A ward name with the parts councils disagree about taken out."""
    name = (name or "").lower().replace("&", " and ").replace("’", "'")
    name = name.replace("saint ", "st ")
    name = _NOISE_WORDS.sub(" ", name)
    return re.sub(r"[^a-z0-9]", "", name)


@dataclass
class SeatCheck:
    seats: int
    councillors: int
    divisions: int
    #: Distinct wards among the scraped councillors. Two spellings of one
    #: division ("Bewdley & Rock", "Bewdley and Rock") count once.
    scraped_divisions: int = 0
    #: Scraped ward value -> the EveryElection division it was matched to.
    matched: dict = field(default_factory=dict)
    #: Scraped ward values that match no division, with their councillors.
    unmatched: dict = field(default_factory=dict)
    #: Divisions no scraped councillor sits in, with their seats.
    missing: dict = field(default_factory=dict)
    #: Division -> (councillors scraped, seats), where they differ.
    over: dict = field(default_factory=dict)
    under: dict = field(default_factory=dict)
    problems: list = field(default_factory=list)
    to_explain: list = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems and not self.to_explain

    def lines(self) -> list:
        """The check as text, one finding per line."""
        lines = [
            f"Seats: {self.councillors} councillors scraped, "
            f"{self.seats} seats in EveryElection",
            f"Wards: {self.scraped_divisions} distinct wards scraped, "
            f"{self.divisions} divisions in EveryElection",
        ]
        lines += [f"PROBLEM: {problem}" for problem in self.problems]
        lines += [f"EXPLAIN: {item}" for item in self.to_explain]
        if self.ok:
            lines.append("OK: every seat in every ward is accounted for")
        return lines


def _match_divisions(scraped: Iterable[str], expected: Iterable[str]) -> dict:
    """
    Pair each scraped ward value with the division it names.

    Exact matches on the normalised name come first. What is left is
    paired where one name contains the other, which
    is how "Ward 3 - Kirkintilloch East", "Stroud: Dursley" and
    "Hythe (BDC)" find their divisions.
    """
    by_normalised = {}
    for name in expected:
        by_normalised.setdefault(normalise_division_name(name), name)

    matched = {}
    leftover = []
    for name in scraped:
        normalised = normalise_division_name(name)
        if normalised in by_normalised:
            matched[name] = by_normalised[normalised]
        else:
            leftover.append(name)

    fuzzy = {}
    for name in leftover:
        normalised = normalise_division_name(name)
        if len(normalised) < 4:
            continue
        candidates = sorted(
            (
                (len(expected_normalised), expected_name)
                for expected_normalised, expected_name in by_normalised.items()
                if len(expected_normalised) >= 4
                and (
                    expected_normalised in normalised
                    or normalised in expected_normalised
                )
            ),
            reverse=True,
        )
        # "Hythe East (BDC)" contains both "Hythe" and "Hythe East": the
        # longer is the one it names. A tie names nothing.
        if candidates and (len(candidates) == 1 or candidates[0][0] > candidates[1][0]):
            fuzzy[name] = candidates[0][1]

    # Two different scraped values loosely matching one division can't
    # both be it: "Town North" and "Town South" are not "Town".
    claims = Counter(fuzzy.values())
    matched.update(
        {name: division for name, division in fuzzy.items() if claims[division] == 1}
    )
    return matched


def _listed(items: dict, limit: int = 8) -> str:
    names = sorted(items)
    text = ", ".join(f"{name!r}" for name in names[:limit])
    if len(names) > limit:
        text += f" and {len(names) - limit} more"
    return text


def check_seats(
    scraped_divisions: Iterable[str],
    divisions: list,
    minimum_share: float = MINIMUM_SHARE_OF_SEATS,
    maximum_share: float = MAXIMUM_SHARE_OF_SEATS,
) -> SeatCheck:
    """
    Compare scraped councillors with a council's divisions.

    `scraped_divisions` is the ward of each councillor, one entry per
    councillor. `divisions` is the list recorded in metadata.json, each a
    dict with `name` and `seats_total`. The shares are the bounds outside
    which the count alone is a problem; a scraper that sets its own passes
    them in, so this agrees with what fails its run.
    """
    scraped = Counter(division or "" for division in scraped_divisions)
    seats_by_division = {
        division["name"]: division["seats_total"] for division in divisions
    }
    check = SeatCheck(
        seats=sum(seats_by_division.values()),
        councillors=sum(scraped.values()),
        divisions=len(seats_by_division),
    )
    check.matched = _match_divisions(scraped, seats_by_division)
    check.unmatched = {
        name: count for name, count in scraped.items() if name not in check.matched
    }

    check.scraped_divisions = len(set(check.matched.values())) + len(check.unmatched)

    found = Counter()
    for name, division in check.matched.items():
        found[division] += scraped[name]
    for division, seats in seats_by_division.items():
        if not found[division]:
            check.missing[division] = seats
        elif found[division] > seats:
            check.over[division] = (found[division], seats)
        elif found[division] < seats:
            check.under[division] = (found[division], seats)

    share = check.councillors / check.seats if check.seats else 0
    if share < minimum_share:
        check.problems.append(
            f"only {check.councillors} councillors for {check.seats} seats: "
            "the scraper is missing councillors or reading the wrong council"
        )
    elif share > maximum_share:
        check.problems.append(
            f"{check.councillors} councillors for {check.seats} seats: look for "
            "duplicates, former councillors, or people who are not councillors"
        )
    elif check.councillors < check.seats:
        check.to_explain.append(
            f"{check.seats - check.councillors} fewer councillors than seats: "
            "confirm each as a vacancy on the council's site"
        )
    elif check.councillors > check.seats:
        check.to_explain.append(
            f"{check.councillors - check.seats} more councillors than seats: "
            "an elected mayor is fine, anyone else is not"
        )

    if check.scraped_divisions != check.divisions:
        check.problems.append(
            f"{check.scraped_divisions} distinct wards scraped but the "
            f"council has {check.divisions} divisions"
        )
    if check.unmatched:
        check.to_explain.append(
            "ward values that match no division: " + _listed(check.unmatched)
        )
    if check.missing:
        check.to_explain.append(
            "divisions with no councillor scraped: " + _listed(check.missing)
        )
    if check.over:
        check.problems.append(
            "more councillors than seats in: "
            + ", ".join(
                f"{name!r} ({found} for {seats})"
                for name, (found, seats) in sorted(check.over.items())
            )
        )
    if check.under:
        check.to_explain.append(
            "fewer councillors than seats in: "
            + ", ".join(
                f"{name!r} ({found} of {seats})"
                for name, (found, seats) in sorted(check.under.items())
            )
        )
    return check
