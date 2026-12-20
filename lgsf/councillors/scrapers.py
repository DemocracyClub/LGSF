import abc
import contextlib
import datetime
import json
import math
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag
from dateutil.parser import parse

from lgsf.aws_lambda.run_log import RunLog
from lgsf.councillors import CouncillorBase
from lgsf.councillors.exceptions import SkipCouncillorException
from lgsf.councillors.seats import (
    MAXIMUM_SHARE_OF_SEATS,
    MINIMUM_SHARE_OF_SEATS,
    check_seats,
)
from lgsf.scrapers import ScraperBase


class BaseCouncillorScraper(ScraperBase):
    tags = []
    class_tags = []
    ext = "html"
    scraper_object_type = "Councillors"
    service_name = "councillors"

    def __init__(self, options, console):
        super().__init__(options, console)
        self.councillors = set()
        self.new_data = True

    @abc.abstractmethod
    def get_councillors(self):
        pass

    @abc.abstractmethod
    def get_single_councillor(self, councillor_html):
        pass

    def add_councillor(
        self, url, identifier: str, name: str, division: str, party: str
    ):
        assert division, f"No Division for {url}"
        assert name, f"No Name for {url}"
        assert party, f"No Party for {url}"
        assert identifier, f"No Identifier for {url}"
        councillor = CouncillorBase(
            url,
            identifier=identifier,
            name=name,
            division=division,
            party=party,
        )
        return councillor

    @property
    def get_tags(self):
        return self.tags + self.class_tags

    @property
    def report_items(self):
        return list(self.councillors)

    def run(self, run_log: RunLog):
        for councillor_html in self.get_councillors():
            try:
                councillor = self.get_single_councillor(councillor_html)
                self.process_councillor(councillor, councillor_html)
            except SkipCouncillorException:
                continue

        # Finalize storage with run log data
        self.finalize_storage(run_log)

        self.report()

    def prettify_councillor_str(self, councillor_raw_str):
        if isinstance(councillor_raw_str, dict):
            return json.dumps(councillor_raw_str, indent=4)
        if isinstance(councillor_raw_str, Tag):
            return councillor_raw_str.prettify()
        return None

    def process_councillor(self, councillor, councillor_raw_str):
        formatted_councillor_raw_str = self.prettify_councillor_str(councillor_raw_str)

        # Always use storage session for consistent behavior
        self.save_councillor(formatted_councillor_raw_str, councillor)

    def save_councillor(self, raw_content, councillor_obj):
        assert type(councillor_obj) is CouncillorBase, (
            "Scrapers must return a councillor object"
        )
        file_name = "{}.{}".format(councillor_obj.as_file_name(), self.ext)
        self.save_raw(file_name, raw_content)
        self.save_json(councillor_obj)
        # Only someone saved is one of this council's councillors. A scraper
        # can build a councillor and then leave them out: councils sharing
        # a website each skip the other's members once they can see whose
        # they are. Counting those would make Adur's 29 look like 66.
        self.councillors.add(councillor_obj)

    #: A council with fewer members than this hasn't been scraped, it has
    #: been misread. Below it the run commits nothing, since a commit
    #: missing most of the council would read downstream as most of the
    #: council having left.
    #:
    #: The number comes from the seats the council has, where metadata.json
    #: records them: a run must find this share of them. That leaves room
    #: for vacancies but not for half a council.
    minimum_share_of_seats = MINIMUM_SHARE_OF_SEATS

    #: Nor can a council have many more members than seats. A run over
    #: this share of them has picked up people who aren't its councillors
    #: (former ones, another body's members) or the same people twice. An
    #: elected mayor or two listed beside the councillors fits under it.
    maximum_share_of_seats = MAXIMUM_SHARE_OF_SEATS

    #: The minimum for a council whose seats aren't recorded. The smallest
    #: UK councils have 16.
    minimum_councillors = 10

    @property
    def seats_total(self):
        """How many councillors the council elects, or None if not recorded."""
        metadata = getattr(self, "council_metadata", None)
        return metadata.seats_total if metadata else None

    def get_minimum_councillors(self):
        if not self.seats_total:
            return self.minimum_councillors
        return math.ceil(self.seats_total * self.minimum_share_of_seats)

    def get_maximum_councillors(self):
        """The most councillors a run may find, or None for no limit."""
        if not self.seats_total:
            return None
        return math.floor(self.seats_total * self.maximum_share_of_seats)

    def check_before_commit(self):
        found = len(self.councillors)
        seats = f" of {self.seats_total} seats" if self.seats_total else ""
        if found < self.get_minimum_councillors():
            raise ValueError(f"Not many councillors found ({found}{seats})")
        maximum = self.get_maximum_councillors()
        if maximum is not None and found > maximum:
            raise ValueError(
                f"Too many councillors found ({found} for {self.seats_total} seats)"
            )

    def seat_check(self):
        """
        Compare what was scraped with the council's wards and seats.

        Returns None for a council whose divisions aren't recorded.
        """
        if not self.seats_total:
            return None
        return check_seats(
            [councillor.division for councillor in self.councillors],
            self.council_metadata.division_set.divisions,
            minimum_share=self.minimum_share_of_seats,
            maximum_share=self.maximum_share_of_seats,
        )

    def report(self):
        if self.new_data:
            self.console.log(
                f"Found {len(self.councillors)} councillors with some new data"
            )
        else:
            self.console.log(
                f"Found {len(self.councillors)} councillors but no new data"
            )

        # For someone watching a single council, say how the scrape
        # compares with the seats it should have filled.
        if self.options.get("verbose") or self.options.get("report"):
            seat_check = self.seat_check()
            if seat_check is None:
                self.console.log("Seats: no divisions recorded for this council")
            else:
                for line in seat_check.lines():
                    self.console.log(line)


class HTMLCouncillorScraper(BaseCouncillorScraper):
    class_tags = ["html"]

    def get_page(self, url):
        page = self.get_text(url, extra_headers=self.extra_headers)
        return BeautifulSoup(page, "html5lib")

    def get_list_container(self):
        """
        Uses :func:`ScraperBase.get <ScraperBase.get>` to request the
        `base_url` and selects the HTML using the selector defined in
        `list_page['container_css_selector']`

        :return: A :class:`BeautifulSoup` object
        """
        self.base_url_soup = self.get_page(self.base_url)
        selected = self.base_url_soup.select(self.list_page["container_css_selector"])
        if len(selected) > 1:
            raise ValueError("More than one element selected")
        return selected[0]

    def get_councillors(self):
        container = self.get_list_container()
        return container.select(self.list_page["councillor_css_selector"])


class PagedHTMLCouncillorScraper(HTMLCouncillorScraper):
    def get_next_link(self, soup):
        try:
            return urljoin(
                self.base_url,
                soup.select_one(self.list_page["next_page_css_selector"]).a["href"],
            )
        except Exception:
            return None

    def get_councillors(self):
        url = self.base_url
        while url:
            soup = self.get_page(url)

            url = self.get_next_link(soup)
            container = soup.select(self.list_page["container_css_selector"])[0]
            for councillor_html in container.select(
                self.list_page["councillor_css_selector"]
            ):
                yield councillor_html


class ModGovCouncillorScraper(BaseCouncillorScraper):
    class_tags = ["modgov"]
    ext = "xml"

    def run(self, run_log: RunLog):
        wards = self.get_councillors()
        for ward in wards:
            for councillor_xml in ward.find_all("councillor"):
                try:
                    councillor = self.get_single_councillor(ward, councillor_xml)
                    self.process_councillor(councillor, councillor_xml)
                except SkipCouncillorException:
                    continue

        # Finalize storage with run log data
        self.finalize_storage(run_log)

        self.report()

    def format_councillor_api_url(self):
        return "{}/mgWebService.asmx/GetCouncillorsByWard".format(self.base_url)

    def get_councillors(self):
        text = self.get_text(
            self.format_councillor_api_url(), extra_headers=self.extra_headers
        )
        soup = BeautifulSoup(text, features="xml")
        return soup.findAll("ward")

    def get_single_councillor(self, ward, councillor_xml):
        identifier = councillor_xml.find("councillorid").text
        url = "{}/mgUserInfo.aspx?UID={}".format(self.base_url, identifier)
        name = councillor_xml.find("fullusername").text
        division = ward.find("wardtitle").text
        party = councillor_xml.find("politicalpartytitle").text

        councillor = self.add_councillor(
            url,
            identifier=identifier,
            name=name,
            party=party,
            division=division,
        )

        # Emails
        with contextlib.suppress(AttributeError):
            councillor.email = councillor_xml.find("email").text

        # Photos
        with contextlib.suppress(AttributeError):
            councillor.photo_url = councillor_xml.photobigurl.text

        # Terms of office
        start_date, end_date = self.term_of_office(councillor_xml)
        if start_date:
            councillor.start_date = start_date.isoformat()
        if end_date:
            councillor.standing_down = end_date.isoformat()

        if self.exclude_councillor_hook(councillor):
            raise SkipCouncillorException

        return councillor

    def exclude_councillor_hook(self, councillor: CouncillorBase):
        return False

    @staticmethod
    def _term_date(term, tag):
        """A term's start or end, or None for "unspecified" or none."""
        element = term.find(tag)
        text = element.get_text(strip=True) if element else ""
        if not text or text.lower() == "unspecified":
            return None
        try:
            return parse(text, dayfirst=True)
        except (ValueError, OverflowError):
            return None

    def term_of_office(self, councillor_xml, today=None):
        """
        The start and end (datetimes, or None) of the councillor's current
        term, from every term ModernGov lists, not only the last.

        A councillor can lose their seat and come back later, so a record
        can list a term that ended and a later one that hasn't (Reading's
        David Stevens: 2018 to 2022, then from 2024 with no end). So the
        term in force today is used if there is one, else one still to
        begin (elected, not yet in office), else the one that ended last.
        Of several in force, the one that began last: an older term left
        open by mistake (Hertsmere's Caroline Clapper has 2019 with no end
        as well as 2023 to 2027) gives way to it.

        A term that ends before it starts has a mistyped date. Its start is
        not trusted, its end is: West Oxfordshire's Duncan Enright has
        07/05/2028 to 04/05/2028, a term to 2028, and Thanet's Rob Yates
        05/05/2023 to 04/05/2023, which ended long ago.
        """
        today = today or datetime.date.today()
        holder = councillor_xml.find("termsofoffice")
        terms = []
        for term in holder.find_all("termofoffice") if holder else []:
            start = self._term_date(term, "startdate")
            end = self._term_date(term, "enddate")
            if start and end and end < start:
                start = None
            terms.append((start, end))
        if not terms:
            return None, None

        def began(term):
            return term[0] is None or term[0].date() <= today

        def running(term):
            return term[1] is None or term[1].date() >= today

        def latest_start(term):
            start, end = term
            return (start is not None, start, end is not None, end)

        current = [t for t in terms if began(t) and running(t)]
        future = [t for t in terms if not began(t)]
        if current or future:
            return max(current or future, key=latest_start)
        # Every term has ended, so has an end.
        return max(terms, key=lambda t: t[1])


class CMISCouncillorScraper(BaseCouncillorScraper):
    person_block_class_name = "PE_People_PersonBlock"
    division_text = "Ward:"
    class_tags = ["cmis"]

    def get_councillors(self):
        text = self.get_text(
            self.base_url,
            extra_headers=self.extra_headers,
        )
        soup = BeautifulSoup(text, "lxml")
        return soup.findAll("div", {"class": self.person_block_class_name})

    def get_party_name(self, list_page_html):
        return list_page_html.find_all("img")[-1]["title"].replace("(logo)", "").strip()

    def get_single_councillor(self, list_page_html):
        """
        Creates a candidate from a list page card.

        TODO: Pull more info
        """
        url = list_page_html.a["href"]
        identifier = url.split("/id/")[1].split("/")[0]
        name = list_page_html.find("div", {"class": "NameLink"}).getText(strip=True)
        if "Vacancy" in name:
            raise SkipCouncillorException("Vacancy")
        division = list_page_html.find(text=self.division_text).next.strip()
        party = self.get_party_name(list_page_html)

        councillor = self.add_councillor(
            url,
            identifier=identifier,
            name=name,
            party=party,
            division=division,
        )

        text = self.get_text(url)
        soup = BeautifulSoup(text, "lxml")
        with contextlib.suppress(IndexError):
            councillor.email = soup.select(".Email")[0].getText(strip=True)
        return councillor


class JSONCouncillorScraper(BaseCouncillorScraper):
    @abc.abstractmethod
    def get_councillors(self):
        pass
