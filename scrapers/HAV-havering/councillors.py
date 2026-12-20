from lgsf.councillors import SkipCouncillorException
from lgsf.councillors.scrapers import ModGovCouncillorScraper


class Scraper(ModGovCouncillorScraper):
    verify_requests = False

    def get_single_councillor(self, ward, councillor_xml):
        # Havering lists a role as if it were a member: "Chairman of the
        # Planning Committee", with no ward and no party.
        name = councillor_xml.find("fullusername").text
        if name.strip().lower().startswith("chairman of"):
            raise SkipCouncillorException()
        return super().get_single_councillor(ward, councillor_xml)
