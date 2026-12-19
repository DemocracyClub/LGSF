# Councillor scrapers

The scraper classes for councillor data, and the objects they
produce. For running them, see [running-scrapers.md](running-scrapers.md).

There are 4 types of councillor scraper class supported.

All scrapers require a `base_url` property on the class. You can optionally
set a list of `tags` and a `disabled` flag on the class.

### `BaseCouncillorScraper`

This is the most basic scraper class. It requires two methods:
`get_councillors` and `get_single_councillor`.

`get_councillors` must return a iterator that contains the raw content
representing a councillor.

Each item returned will be passed to `get_single_councillor`.

`get_single_councillor` must return a `Councillor` object.

If this pattern doesn’t work for a council, then the required `run` method can
be overridden. Run needs to call `self.save_councillor` with the raw scraped
data for each councillor, and a councillor object, then
`self.finalize_storage(run_log)` and `self.report()`. Nothing is committed
until `finalize_storage`, and it refuses a run that found too few
councillors, so a broken page can't commit a nearly empty council.

### How many councillors is enough

Each council's `metadata.json` records its wards and the seats in each
(`division_set`), taken from EveryElection by `manage.py metadata update`.
A run must find at least 80% of those seats (`minimum_share_of_seats`) or it
fails with `Not many councillors found (16 of 40 seats)` and commits nothing.
A council with no divisions recorded falls back to a minimum of ten
(`minimum_councillors`). A run that finds more than 120% of the seats
(`maximum_share_of_seats`) fails too, with `Too many councillors found
(123 for 100 seats)`: it has picked up former councillors, another body's
members, or the same people twice. Nothing is fetched from EveryElection during a
scrape.

With `-v` or `--report`, a run also prints a ward-by-ward comparison
(`lgsf/councillors/seats.py`): councillors against seats, distinct wards
against divisions, wards over or under their seats, and ward values that
match no division. Lines marked `PROBLEM` mean the scrape shouldn't be
trusted until someone has looked; lines marked `EXPLAIN` are usually a
vacancy or an elected mayor. This comparison never fails a run — it is there
for whoever is fixing the scraper.

### `HTMLCouncillorScraper`

Expects a dict containing CSS selectors for example:

```python
list_page = {
	"container_css_selector": ".container .col-md-8",
	"councillor_css_selector": ".col-sm-3",
}
```

Where `container_css_selector` is the CSS selector for the elements that
contains a list of councillors, and `councillor_css_selector` is the selector
for each element that contains a single councillor.

The `get_single_councillor` method is required, and needs to return
`Councillor` object.

### PagedHTMLCouncillorScraper

A subclass of `HTMLCouncillorScraper` that supports pagination in on the
container page (the list of coucillors is split over different pages).

Looks for a new key in `self.list_page` called `"next_page_css_selector"`
and uses that to iterate over the pages calling `get_single_councillor` for
each as it goes.

### CMISCouncillorScraper

This is a scraper sub-class for councils using CMIS. You can tell these
because they normally have `CMIS` in the URL somewhere.

All that should be required is a `base_url`. This normally ends in
`Councillors.aspx` or `Members.aspx` and is the list of councillors per ward.

### ModGovCouncillorScraper

Similar to the CMIS class, this scrapes ModernGov URLs. ModernGov sites have
URLs that contain something like `mgMemberIndex.aspx`. If `mg` is in the URL,
it’s likely it’s a ModGov site. You can test this by looking for the WDSL page.

If the URL with councillors on is
`http://democracy.kirklees.gov.uk/mgMemberIndex.aspx` then try requesting
`http://democracy.kirklees.gov.uk/ mgWebService.asmx?WSDL`. If you see XML,
then it's using ModGov with the API turned on.

The `base_url` should be the URL above the `mgWebService.asmx` script, e.g.
`http://democracy.kirklees.gov.uk/` or
`http://democracy.kirklees.gov.uk/councillors/` if it’s installed at a
sub-path.

A councillor's `start_date` and `standing_down` come from their terms of
office, ModernGov's `<termsofoffice>`. Every term is read, not only the
last: a councillor can lose their seat and come back at a later election, so
a record can list a term that ended and a later one that hasn't (Reading's
David Stevens: 2018 to 2022, then from 2024 with no end). The term in force
today is used if there is one, else one still to begin, else the one that
ended last; of several in force, the one that began last. An end of
"unspecified" leaves `standing_down` unset. A term that ends before it
starts has a mistyped date: its start is ignored and its end kept
(`ModGovCouncillorScraper.term_of_office`).


## Skipping councillors

The contract of `get_single_councillor` is that it must return a
`Councillor` object.

However in some cases the source requires that this can't happen. Two examples:

1. With `HTMLCouncillorScraper` when iteration over all rows in a table, we
   sometimes see inline header rows. They can get passed to
   `get_single_councillor`, but don't contain a councillor
2. Adur and Worthing have one page for all their councillors and we need to
   remove Adur councillors from Worthing's scraper and vise versa.

To deal with this we have `SkipCouncillorException`. If
`get_single_councillor` raises this exception then the loop continues on to
the next councillor.

## Councillor objects

All scrapers in some way need to make a set of councillor objects.
`CMISCouncillorScraper` and `ModGovCouncillorScraper` handle this
automatically, but the `HTMLCouncillorScraper` and `BaseCouncillorScraper`
don’t.

Councillor objects require a `url`, `identifier`, `name`, `party` and
`division`:

```python
from lgsf.councillors import CouncillorBase

councillor = CouncillorBase(
    url,
    identifier=identifier,
    name=name,
    party=party,
    division=division,
)
```

All councillor scrapers need to have `self.councillors = set()`, and each
scraper needs to populate this with `Councillor` objects.
