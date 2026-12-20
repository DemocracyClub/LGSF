from lgsf.councillors.scrapers import ModGovCouncillorScraper
from lgsf.scrapers.base import ScraperBase


class Scraper(ModGovCouncillorScraper):
    verify_requests = False

    # The site's firewall turns away the odd request with a 403; the same
    # request a few seconds later goes through.
    retries = 4
    RETRY_STATUSES = ScraperBase.RETRY_STATUSES | {403}
