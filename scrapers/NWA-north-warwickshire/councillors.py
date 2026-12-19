import re
from urllib.parse import urljoin

from lgsf.councillors import SkipCouncillorException
from lgsf.councillors.scrapers import HTMLCouncillorScraper


class Scraper(HTMLCouncillorScraper):
    list_page = {
        "container_css_selector": ".list--listing",
        "councillor_css_selector": "article.listing",
    }

    def get_single_councillor(self, councillor_html):
        url = urljoin(self.base_url, councillor_html.a["href"])
        soup = self.get_page(url)

        name = (
            soup.select_one(".page__heading-container h1")
            .get_text(strip=True)
            .replace("Councillor ", "")
        )

        if "vacant" in name.lower():
            raise SkipCouncillorException("Vacant seat")

        ward = (
            soup.find("strong", text=re.compile("Ward:"))
            .find_parent("p")
            .get_text(strip=True)
            .replace("Ward:", "")
            .strip()
        )

        party = (
            soup.find("strong", text=re.compile("Party:"))
            .find_parent("p")
            .get_text(strip=True)
            .replace("Party:", "")
            .strip()
        )

        councillor = self.add_councillor(
            url,
            identifier=url,
            name=name,
            party=party,
            division=ward,
        )
        email = soup.select_one("a[href^=mailto]")
        if email:
            councillor.email = email["href"].replace("mailto:", "").strip()
        image = soup.select_one(".image--feature")
        if image:
            councillor.photo_url = urljoin(
                self.base_url,
                image["src"],
            )
        return councillor
