---
name: lgsf-councillors
description: Write and fix LGSF councillor scrapers - the councillor scraper classes, what a Councillor object needs, and how to skip rows that are not councillors.
when_to_use: Working on a council's councillors.py, on lgsf/councillors/, or on councillor data generally.
paths: scrapers/*/councillors.py, lgsf/councillors/**
---

# Councillor scrapers

Councillor scrapers produce a set of `CouncillorBase` objects, one per
councillor. Full reference in `docs/councillor-scrapers.md`.

For running them, the dev loop and diagnosing failures, see the `lgsf-run`
skill.

## Choosing a class

| Council's site | Class | Usually needs |
| --- | --- | --- |
| ModernGov | `ModGovCouncillorScraper` | nothing but a `base_url` in metadata |
| CMIS | `CMISCouncillorScraper` | nothing but a `base_url` in metadata |
| Anything else, one page | `HTMLCouncillorScraper` | CSS selectors and `get_single_councillor` |
| Anything else, paginated | `PagedHTMLCouncillorScraper` | as above plus a next-page selector |
| A JSON API | `JSONCouncillorScraper` | a `get_single_councillor` over the parsed feed |

Scaffold one rather than writing it from scratch:

```bash
uv run python manage.py templates --council ABC \
    --template councillor_scraper_html \
    --context base_url https://example.gov.uk/councillors
```

## The contract

`get_single_councillor` must return a councillor built with
`self.add_councillor()`, which requires `url`, `identifier`, `name`, `party`
and `division`. All five are asserted, so a missing one fails loudly.

`identifier` must be stable across runs — an id from the source system, not a
row number. It becomes the filename, so an unstable one silently creates
duplicates.

Where a row isn't a councillor — an inline header row, or a neighbouring
council's members on a shared site — raise `SkipCouncillorException` and the
loop moves on.

## Checking a scrape against the council's seats

`metadata.json` records each council's wards and how many councillors each
elects (`division_set`, from EveryElection). A `-v` or `--report` run ends
with the comparison:

```
Seats: 48 councillors scraped, 48 seats in EveryElection
Wards: 17 distinct wards scraped, 16 divisions in EveryElection
PROBLEM: 17 distinct wards scraped but the council has 16 divisions
EXPLAIN: ward values that match no division: 'No Ward'
EXPLAIN: fewer councillors than seats in: 'Westgate' (2 of 3)
```

**A scraper is not fixed while this shows a `PROBLEM` or an `EXPLAIN` you
haven't accounted for.** A run that finds fewer than 80% of the seats, or
more than 120%, fails outright (`Not many councillors found (16 of 40 seats)`,
`Too many councillors found (123 for 100 seats)`). Everything in between
still runs, so the judgement is yours:

- `PROBLEM` — the count is far out, the number of distinct wards differs from
  the number of divisions, or a ward holds more councillors than it has seats.
  Fix the scraper, or show from the council's site why the data is right.
- `EXPLAIN` — probably innocent. Find the reason and say what it is.
- `OK` — every seat in every ward is accounted for.

Work out which each difference is from the council's own site, not by
guessing:

| What the check shows | Usually | Confirm by |
| --- | --- | --- |
| A ward one short; total one short | A vacancy | The ward's page or the councillor list saying "vacant", or a by-election notice |
| A division with no councillor at all | Every seat vacant (single-seat wards), or the scraper skips that ward | Opening that ward on the site |
| One extra person in `No Ward`, `All`, `Citywide` | An elected mayor — fine | Their page naming them as mayor |
| Someone in `No Ward` **and** a ward one short | A councillor whose ward the scraper failed to read — a bug | Their page; fix the ward |
| A ward over its seats, another one short | Someone filed under the wrong ward, or a former councillor still listed | Both wards on the site |
| Many extra people | Former councillors, aldermen, co-opted or parish members, or duplicates from an unstable `identifier` | The list page; skip them with `SkipCouncillorException` |
| Most ward values match no division | Wrong council, or new boundaries | The council name on the page; when the wards last changed |
| A few ward values match no division | The council spells it differently, or EveryElection has a typo | Compare the two names |

Matching already allows for how councils write names ("Ward 3 - X",
"X Ward", "&" for "and"), so a ward value that still matches nothing is worth
reading closely.

If the council's site and EveryElection genuinely disagree — new boundaries
the site hasn't caught up with, or the reverse — leave the scraper alone and
report the disagreement. Never bend a scraper to make the numbers agree.

Put the `Seats:` and `Wards:` lines in the PR, with the explanation for each
`PROBLEM` and `EXPLAIN` line.

"Seats: no divisions recorded" means the metadata lacks them: run
`uv run python manage.py metadata update --council ABC`.

## When a council moves CMS

A name resolution failure, or a 404 on a `base_url` that used to work, usually
means the council has moved — often onto ModernGov. Search for
"<council name> councillors", find the live page, then read the CMS off the
URL:

| URL contains | CMS | Switch the class to |
| --- | --- | --- |
| `mgMemberIndex.aspx`, or any `mg*.aspx` | ModernGov | `ModGovCouncillorScraper` |
| `cmis.uk.com`, `/cmis5/`, or a `cmis.` host | CMIS | `CMISCouncillorScraper` |
| neither | bespoke | `HTMLCouncillorScraper`, plus selectors |

Moving to ModernGov or CMIS usually shrinks the scraper body to `pass` — both
work from `base_url` alone.

Put the new URL in the council's `metadata.json` under
`services.councillors.base_url`, **not** on the class. A `base_url` set on the
class is overwritten from metadata at runtime, so a scraper that only sets it
there runs against nothing.

## Storage

Councillors use `StorageMode.REPLACE`: each run clears what came before,
because the current set is the whole truth and someone who has left should
disappear. Do not change this to accumulate.

## Related

- `docs/councillor-scrapers.md` — classes, the councillor object, skipping
- `docs/running-scrapers.md` — running and diagnosing
