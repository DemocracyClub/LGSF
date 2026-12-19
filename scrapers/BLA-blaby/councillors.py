import re
from urllib.parse import urljoin

from slugify import slugify

from lgsf.councillors import SkipCouncillorException
from lgsf.councillors.scrapers import HTMLCouncillorScraper


class Scraper(HTMLCouncillorScraper):
    """
    Blaby uses ModernGov, but has hidden the profile page of all but one
    councillor, and the web service (GetCouncillorsByWard) only returns
    councillors with a public profile. The table view of the member index
    still lists everyone, so that is scraped instead.
    """

    list_page = {
        "container_css_selector": "table.mgStatsTable tbody",
        "councillor_css_selector": "tr",
    }

    def get_list_container(self):
        self.list_url = urljoin(
            self.base_url + "/", "mgMemberIndex.aspx?FN=WARD&VW=TABLE&PIC=1"
        )
        self.base_url_soup = self.get_page(self.list_url)
        return self.base_url_soup.select_one(self.list_page["container_css_selector"])

    def get_single_councillor(self, councillor_html):
        cells = councillor_html.find_all("td")
        if len(cells) < 4:
            raise SkipCouncillorException()

        # Kept as the web service gave it ("Councillor Jane Smith"), so the
        # names and file names don't change from earlier scrapes
        name = cells[1].p.get_text(" ", strip=True)
        if "vacan" in name.lower():
            raise SkipCouncillorException("Vacant seat")
        party = cells[2].get_text(strip=True)
        division = cells[3].get_text(strip=True)
        if not division:
            # One councillor is listed without a ward. The web service
            # called this "No Ward", so keep the same value
            division = "No Ward"

        # The ModernGov ID, as the web service gave it, is in the profile
        # link if there is one and in the path of the photo otherwise
        identifier = None
        photo_url = None
        link = cells[1].select_one("a[href*='mgUserInfo.aspx']")
        image = cells[0].select_one("img[src*='Info']")
        if image:
            photo_url = urljoin(self.list_url, image["src"]).replace(
                "smallpic", "bigpic"
            )
        if link:
            identifier = re.search(r"UID=(\d+)", link["href"]).group(1)
        elif image:
            identifier = str(int(re.search(r"Info(\d+)", image["src"]).group(1)))
        if identifier:
            url = urljoin(self.list_url, f"mgUserInfo.aspx?UID={identifier}")
        else:
            identifier = slugify(name)
            url = self.list_url

        councillor = self.add_councillor(
            url,
            identifier=identifier,
            name=name,
            party=party,
            division=division,
        )

        email = cells[1].select_one("a[href^=mailto]")
        if email:
            councillor.email = email["href"].replace("mailto:", "").strip()
        if photo_url:
            councillor.photo_url = photo_url

        return councillor
