from lgsf.minutes.scrapers import ModGovMinutesScraper


class Scraper(ModGovMinutesScraper):
    verify_requests = False
    documents_use_base_url_scheme = True
