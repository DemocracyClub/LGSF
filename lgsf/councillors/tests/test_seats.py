"""
Checking scraped councillors against a council's seats.

The cases are ones found in real councils' data: a vacancy, an elected
mayor listed with no ward, a scraper holding a different council's
members, and councils that write their ward names in their own way.
"""

from lgsf.councillors.seats import check_seats, normalise_division_name


def divisions(**seats):
    return [{"name": name, "seats_total": count} for name, count in seats.items()]


THREE_WARDS = divisions(**{"Abbey": 2, "Castle & Priory": 2, "St Mary's": 1})


def test_every_seat_filled_is_ok():
    check = check_seats(
        ["Abbey", "Abbey", "Castle & Priory", "Castle & Priory", "St Mary's"],
        THREE_WARDS,
    )

    assert check.ok
    assert (check.councillors, check.seats) == (5, 5)
    assert (check.scraped_divisions, check.divisions) == (3, 3)


def test_ward_names_match_however_the_council_writes_them():
    check = check_seats(
        [
            "Abbey Ward",
            "Ward 1 - Abbey",
            "Castle and Priory",
            "CASTLE AND PRIORY WARD",
            "Anytown: St. Marys (ADC)",
        ],
        THREE_WARDS,
    )

    assert check.ok, check.lines()


def test_two_spellings_of_one_ward_count_as_one_ward():
    check = check_seats(
        ["Abbey", "Abbey", "Castle & Priory", "Castle and Priory", "St Mary's"],
        THREE_WARDS,
    )

    assert check.scraped_divisions == 3
    assert check.ok


def test_a_vacancy_is_something_to_explain_not_a_problem():
    check = check_seats(
        ["Abbey", "Castle & Priory", "Castle & Priory", "St Mary's"], THREE_WARDS
    )

    assert not check.problems
    assert check.under == {"Abbey": (1, 2)}
    assert any("fewer councillors than seats" in item for item in check.to_explain)


def test_a_ward_with_nobody_in_it_fails_the_ward_count():
    check = check_seats(["Abbey", "Abbey", "Castle & Priory"] * 1, THREE_WARDS)

    assert check.missing == {"St Mary's": 1}
    assert any("2 distinct wards scraped" in problem for problem in check.problems)


def test_an_elected_mayor_with_no_ward_is_flagged_for_a_look():
    check = check_seats(
        [
            "Abbey",
            "Abbey",
            "Castle & Priory",
            "Castle & Priory",
            "St Mary's",
            "No Ward",
        ],
        THREE_WARDS,
    )

    assert check.unmatched == {"No Ward": 1}
    assert any("4 distinct wards scraped" in problem for problem in check.problems)
    assert any("1 more councillors than seats" in item for item in check.to_explain)


def test_more_councillors_than_a_ward_has_seats_is_a_problem():
    check = check_seats(
        ["Abbey", "Abbey", "Abbey", "Castle & Priory", "St Mary's"], THREE_WARDS
    )

    assert check.over == {"Abbey": (3, 2)}
    assert any("'Abbey' (3 for 2)" in problem for problem in check.problems)


def test_another_councils_members_are_a_problem():
    """Ards and North Down's data once held Armagh's councillors."""
    check = check_seats(
        ["Armagh", "Armagh", "Banbridge", "Craigavon"],
        divisions(**{"Bangor Central": 6, "Comber": 5, "Holywood & Clandeboye": 5}),
    )

    assert any("only 4 councillors for 16 seats" in p for p in check.problems)
    assert len(check.unmatched) == 3
    assert len(check.missing) == 3


def test_far_too_many_councillors_is_a_problem():
    check = check_seats(["Abbey"] * 4 + ["Castle & Priory"] * 4, THREE_WARDS)

    assert any("8 councillors for 5 seats" in problem for problem in check.problems)


def test_a_scraper_can_allow_itself_more_councillors():
    """The City of London lists its aldermen beside its common councillors."""
    wards = ["Abbey"] * 3 + ["Castle & Priory"] * 3 + ["St Mary's"]

    assert any(
        "7 councillors for 5 seats" in p
        for p in check_seats(wards, THREE_WARDS).problems
    )
    assert not any(
        "7 councillors for 5 seats" in p
        for p in check_seats(wards, THREE_WARDS, maximum_share=1.5).problems
    )


def test_a_fuzzy_match_two_wards_both_claim_is_given_to_neither():
    check = check_seats(
        ["Town North", "Town South"], divisions(**{"Town": 2, "Village": 1})
    )

    assert set(check.unmatched) == {"Town North", "Town South"}


def test_normalising_keeps_what_tells_wards_apart():
    assert normalise_division_name("Hythe East") != normalise_division_name(
        "Hythe West"
    )
    assert normalise_division_name("St. Mary's Ward") == normalise_division_name(
        "Saint Marys"
    )
