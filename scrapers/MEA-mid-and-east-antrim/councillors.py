from urllib.parse import urljoin

from slugify import slugify

from lgsf.councillors import SkipCouncillorException
from lgsf.councillors.scrapers import HTMLCouncillorScraper


class Scraper(HTMLCouncillorScraper):
    """
    The list page links to one page per District Electoral Area. Each of
    those has a table with a row per councillor: there are no pages for
    individual councillors.
    """

    def get_councillors(self):
        soup = self.get_page(self.base_url)
        rows = []
        for link in soup.select("a.item__link[href*=elected-members]"):
            url = urljoin(self.base_url, link["href"])
            dea_page = self.get_page(url)
            division = (
                dea_page.h1.get_text(strip=True).replace("elected members", "").strip()
            )
            for row in dea_page.select(".a-body table tr"):
                # The row is what gets saved as the raw file, so carry the
                # page's details on it rather than alongside it
                row["data-url"] = url
                row["data-division"] = division
                rows.append(row)
        return rows

    def get_single_councillor(self, councillor_html):
        row = councillor_html
        url = row["data-url"]
        division = row["data-division"]
        if not row.h2:
            raise SkipCouncillorException()

        name = (
            row.h2.get_text(" ", strip=True)
            .replace("\xa0", " ")
            .replace("Councillor ", "")
            .replace("Alderman ", "")
            .replace("Cllr ", "")
            .strip()
        )
        if "vacan" in name.lower():
            raise SkipCouncillorException("Vacant seat")
        party = row.h3.get_text(" ", strip=True)

        councillor = self.add_councillor(
            url=url,
            identifier=slugify(name),
            name=name,
            division=division,
            party=party,
        )

        email = row.select_one("a[href^=mailto]")
        if email:
            councillor.email = email["href"].replace("mailto:", "").strip()

        image = row.select_one("img[data-fallback-src]")
        if image:
            councillor.photo_url = urljoin(self.base_url, image["data-fallback-src"])

        return councillor
