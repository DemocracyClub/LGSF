from lgsf.councillors import SkipCouncillorException
from lgsf.councillors.scrapers import ModGovCouncillorScraper


class Scraper(ModGovCouncillorScraper):
    # The City lists two bodies together: the Court of Common Council,
    # which is this organisation and has 100 seats, and the Court of
    # Aldermen, a separate one (LND-alder) with a seat in each of the 25
    # wards. Until the aldermen have a scraper of their own they are kept
    # here, so a full scrape is 125 people for 100 seats.
    maximum_share_of_seats = 1.25

    def get_single_councillor(self, ward, councillor_xml):
        # Empty seats are listed as people called
        # "VACANCY - Ward of Aldgate (x2)".
        name = councillor_xml.find("fullusername").text
        if "vacancy" in name.lower():
            raise SkipCouncillorException()
        return super().get_single_councillor(ward, councillor_xml)
