---
name: lgsf-scraper
description: Maintain and fix Local Government Scraper Framework (LGSF) scrapers for UK councils. Diagnose issues, update broken scrapers, and create new ones.
when_to_use: Fixing a broken councillor scraper, working through the failing list, or writing a councillor scraper for a council that has none.
---

# LGSF Scraper Maintenance Skill

You are helping maintain LGSF (Local Government Scraper Framework) scrapers that collect councillor data from UK local government websites.

## ⚠️ CRITICAL HARD RULE: NEVER MODIFY LGSF LIBRARY CODE ⚠️

**YOU MUST NEVER EDIT FILES IN THE `lgsf/` DIRECTORY.**

- ❌ **NEVER** modify `lgsf/councillors/scrapers.py` (base classes)
- ❌ **NEVER** modify `lgsf/commands/base.py` (command framework)
- ❌ **NEVER** modify any other files in `lgsf/` directory
- ✅ **ONLY** modify scraper files in `scrapers/[COUNCIL_CODE]/` directory
- ✅ **ONLY** modify metadata files in `scrapers/[COUNCIL_CODE]/metadata.json`

**Why this rule exists:**
- The LGSF library is shared across ALL scrapers
- Changes to library code affect every single council scraper
- Only humans can make framework-level decisions
- Scraper-specific fixes belong in scraper code, not the library

**What to do if you find a bug in the base class:**
1. Work around it by overriding methods in the scraper
2. Report the bug to the human with:
   - File and line number of the bug
   - What the bug is
   - How you worked around it in the scraper
3. Let the human decide whether to fix it in the library

**Examples:**
```python
# ❌ WRONG - Editing base class
# File: lgsf/councillors/scrapers.py
class CMISCouncillorScraper:
    def get_party_name(self, html):
        # Fixing bug here - DON'T DO THIS!
        ...

# ✅ CORRECT - Override in scraper
# File: scrapers/NOW-norwich/councillors.py
class Scraper(CMISCouncillorScraper):
    def get_party_name(self, html):
        # Work around base class bug here
        ...
```

This is a HARD RULE. Breaking it will cause problems for the entire project.

This skill is the working guide for fixing scrapers. The shorter reference
skills beside it cover the framework itself: `lgsf-run` (commands, the
failing feeds, diagnosing), `lgsf-councillors`, `lgsf-minutes` and
`lgsf-decisions`.

## Before you start: you need a browser you can control

**Fixing scrapers needs a real browser that the agent can drive.** Many
council sites build their pages with JavaScript, sit behind Cloudflare or
Incapsula challenges, or lazy-load photos and emails. Fetching the HTML with
`curl` or a plain HTTP request shows none of that, and a fix written from it
is a guess.

Check before doing anything else. If you have no browser tools (for example
`mcp__playwright__*`), **stop and tell the person you are working with to
install one**. Do not carry on without it for anything beyond a `base_url` or
certificate fix. The Playwright MCP server is the one this skill assumes:

```bash
claude mcp add playwright npx @playwright/mcp@latest
```

Then restart Claude Code so the tools load. The first use downloads a
browser; if it reports one missing, run `npx playwright install chromium`.

If a browser really can't be installed where you are running (a scheduled or
cloud agent, say), only take on fixes that need no page inspection — a moved
URL, `http` to `https`, a certificate error, a switch to ModernGov or CMIS —
and report every other council as needing someone with a browser, rather
than attempting it.

## Key Information

### Project Structure
- Each council has a package in `scrapers/[COUNCIL_CODE]/`
- Council codes come from the MHCLG register (3-letter codes like KIR, ECA, ELS)
- Each council package contains `councillors.py` with a `Scraper` class
- Running scrapers creates a `data/` directory with raw and JSON output

### Running Scrapers
This project uses `uv` for dependency management. Always run scrapers with `uv run`:

```bash
# Run a specific council
uv run manage.py councillors --council [COUNCIL_CODE] -v

# Run all councils
uv run manage.py councillors --all-councils
```

### Scraper Types

There are 4 main scraper classes:

1. **CMISCouncillorScraper** - For CMIS systems (URL contains "CMIS")
   - Only needs `base_url` (usually ends in Councillors.aspx or Members.aspx)
   - Often works with just `class Scraper(CMISCouncillorScraper): pass`
   - If base class has bugs, override methods in the scraper (never modify base class)

2. **ModGovCouncillorScraper** - For ModernGov systems
   - **How to identify ModernGov**:
     - Look for `mg*.asmx` URLs in councillor detail pages (e.g., `mgWebService.asmx`, `mgUserInfo.aspx`)
     - Check for `mgMemberIndex.aspx` (councillors listing page)
     - Check for `uuCoverPage.aspx` (ModGov install home page)
     - Common domain patterns: `moderngov.{council}.gov.uk` or `democracy.{council}.gov.uk`
   - **Setting base_url**:
     - Set to the URL **before** `mgMemberIndex.aspx`
     - Could be TLD: `https://democracy.councilname.gov.uk`
     - Or sub-path: `https://councilname.gov.uk/democracy/`
     - Example: If councillors are at `https://democracy.merton.gov.uk/mgMemberIndex.aspx`, set `base_url = "https://democracy.merton.gov.uk"`
   - Test if ModGov API is available: check `[base_url]/mgWebService.asmx?WSDL` returns XML

3. **HTMLCouncillorScraper** - For custom HTML pages (see detailed guide below)
   - Requires `list_page` dict with CSS selectors
   - Must implement `get_single_councillor(councillor_html)` method

4. **PagedHTMLCouncillorScraper** - Like HTMLCouncillorScraper but with pagination (see detailed guide below)
   - Adds `next_page_css_selector` to `list_page` dict

5. **BaseCouncillorScraper** - Most flexible, for complex cases
   - Must implement `get_councillors()` and `get_single_councillor()`

## Custom HTML Scrapers - Detailed Guide

Custom HTML scrapers are used when the council website doesn't use ModernGov or CMIS. This is the most common scraper type with many edge cases.

### HTMLCouncillorScraper - Basic Structure

**Minimum requirements:**

1. **Define `list_page` dict** with CSS selectors:
```python
list_page = {
    "container_css_selector": ".councillors-list",  # Element containing all councillors
    "councillor_css_selector": ".councillor-item",  # Selector for each individual councillor
}
```

2. **Implement `get_single_councillor(councillor_html)`**:
```python
def get_single_councillor(self, councillor_html):
    # Extract data from councillor_html (BeautifulSoup element)
    url = urljoin(self.base_url, councillor_html.a["href"])

    # Usually need to visit the individual councillor page
    soup = self.get_page(url)

    # Extract required fields
    name = (
        soup.h1.get_text(strip=True)
        .replace("Councillor ", "")
        .replace("Cllr ", "")
        .strip()
    )
    party = soup.select_one(".party").get_text(strip=True)
    division = soup.select_one(".ward").get_text(strip=True)

    # Create and return councillor object
    councillor = self.add_councillor(
        url,
        identifier=url,  # Often use URL as identifier if no explicit ID
        name=name,
        party=party,
        division=division,
    )

    # Optional fields
    councillor.email = soup.select_one("a[href^=mailto]")["href"].split(":")[1]
    councillor.photo_url = urljoin(self.base_url, soup.select_one("img")["src"])

    return councillor
```

### PagedHTMLCouncillorScraper - With Pagination

For sites where councillors are split across multiple pages:

```python
from lgsf.councillors.scrapers import PagedHTMLCouncillorScraper

class Scraper(PagedHTMLCouncillorScraper):
    list_page = {
        "container_css_selector": ".councillors-table",
        "councillor_css_selector": "tr",
        "next_page_css_selector": "a[rel=next]",  # Link to next page
    }

    def get_single_councillor(self, councillor_html):
        # Same as HTMLCouncillorScraper
        ...
```

The framework automatically follows the `next_page_css_selector` link to get all pages.

### Common Patterns

**1. Skipping non-councillor rows (headers, vacancies, etc.):**
```python
from lgsf.councillors import SkipCouncillorException

def get_single_councillor(self, councillor_html):
    # Skip table headers
    if councillor_html.find_all("th"):
        raise SkipCouncillorException()

    # Skip vacancies
    name = soup.h1.get_text(strip=True)
    if "vacant" in name.lower():
        raise SkipCouncillorException("Vacant seat")

    # Continue with normal processing...
```

**2. Building URLs with urljoin:**
```python
from urllib.parse import urljoin

# Always use urljoin for relative URLs
url = urljoin(self.base_url, councillor_html.a["href"])
photo_url = urljoin(self.base_url, soup.img["src"])
```

**3. Extracting text with common patterns:**
```python
import re

# Find by label text and get next element
party = soup.find("dt", text=re.compile("Party")).find_next_sibling("dd").get_text(strip=True)
ward = soup.find("h2", text=re.compile("Ward")).find_next("p").get_text(strip=True)

# Party might be in strong tags (common pattern)
party = soup.select("strong")[1].get_text(strip=True).replace(" Member", "").strip()

# Clean up common prefixes - chain multiple replace() for variations
# ALWAYS remove both "Councillor" and "Cllr" variations
name = (
    name.replace("Councillor ", "")  # Full title with space
        .replace("Cllr ", "")        # Short form with space
        .replace("Cllr", "")         # Without space (handles "CllrName")
        .strip()
)
```

**4. Optional fields with error handling:**
```python
import contextlib

# Email might not exist
with contextlib.suppress(AttributeError, IndexError):
    councillor.email = soup.select_one("a[href^=mailto]")["href"].split(":")[1]

# Photo — always try hard (see "Photo extraction" section below)
image = soup.select_one("img")
if image:
    img_src = image.get("data-src") or image.get("src")
    if img_src and not img_src.startswith("data:"):
        councillor.photo_url = urljoin(self.base_url, img_src)
```

**IMPORTANT: Images must be absolute URLs**
- Always use `urljoin(self.base_url, img_src)` for relative URLs
- Never save `data:` URLs (base64 placeholders) as photo_url
- Always check `data-src` before `src` — many councils lazy-load images and `src` is just a placeholder:
```python
image = soup.select_one("img")
if image:
    img_src = image.get("data-src") or image.get("src")
    if img_src and not img_src.startswith("data:"):
        councillor.photo_url = urljoin(self.base_url, img_src)
```

**5. Extracting email addresses:**
```python
# From mailto link
email = soup.select_one("a[href^=mailto]")["href"].split(":")[1]

# From text
email = soup.find("span", text=re.compile("@")).get_text(strip=True)

# Handling obfuscation
email = email.replace("%40", "@")
email = email.split("=")[-1]
```

**6. Handling Cloudflare Email Protection:**

Some councils use Cloudflare Email Protection which obfuscates emails to prevent spam bots. The emails are XOR-encoded in the HTML and decoded by JavaScript.

**How to identify:** Look for `<span class="__cf_email__" data-cfemail="...">` in the HTML, or the scraper returns `None` for emails that you can see in Playwright/browser.

**Solution:** Use the `decode_cfemail` function (already exists in ERW scraper):

```python
def decode_cfemail(hexstr: str) -> str:
    data = bytes.fromhex(hexstr)
    key = data[0]
    return bytes(b ^ key for b in data[1:]).decode("utf-8")

# In get_single_councillor():
cf_email = soup.select_one("span.__cf_email__")
if cf_email and cf_email.get("data-cfemail"):
    councillor.email = decode_cfemail(cf_email["data-cfemail"])
```

**Important notes:**
- The default `wreq` HTTP library handles Cloudflare bot protection well - DON'T add `extra_headers` unless switching to a different HTTP library
- Adding browser headers doesn't help with Cloudflare when using `wreq` (the default)
- Only change `http_lib` or add headers if a human decides it's necessary

**Councils known to use Cloudflare Email Protection:**
- SAY (South Ayrshire)
- ERW (East Renfrewshire)

### Advanced: Overriding get_councillors()

For complex cases where the default list extraction doesn't work:

```python
def get_councillors(self):
    container = self.get_list_container()
    councillors = []

    # Example: Need to iterate through wards first, then get councillors per ward
    for ward in container.select(".ward-link"):
        ward_url = urljoin(self.base_url, ward["href"])
        ward_page = self.get_page(ward_url)
        councillors += ward_page.select(".councillor-item")

    return councillors
```

### Common CSS Selector Tips

When using Playwright to inspect pages:

- **Container selector**: Usually a `<div>`, `<table>`, or `<ul>` that wraps ALL councillors
  - Examples: `.councillors-list`, `table.members`, `.view-content`, `article`, `.contentcontainer`
  - Be specific - `.contentcontainer` vs `article` can make a difference

- **Councillor selector**: Each individual councillor element
  - Examples: `.councillor-card`, `tr`, `.views-row`, `li.member`, `.pt-cv-content-item`
  - Should select multiple elements (one per councillor)

- **Next page selector**: Link to next page in pagination
  - Examples: `a[rel=next]`, `.pager__item--next`, `ul.paging li:last-child`

- **Party selector**: Common patterns for finding party affiliation
  - In `<strong>` tags (check with `soup.select("strong")` and find the right index)
  - In definition lists: `soup.find("dt", text=re.compile("Party")).find_next_sibling("dd")`
  - In paragraphs: `soup.select("p")[index]` (but be careful - index can vary)
  - Often has "Member" suffix that needs removing: `.replace(" Member", "")`

- **Contact sections**: Often use specific containers
  - `.bgcontainer`, `.contact-details`, `.memberDetailsContact`
  - Email links: `a[href^=mailto]`

### Debugging Custom HTML Scrapers

1. **Use Playwright** to inspect the page structure visually
   - Look at the actual page to find the right selectors
   - Check if elements are in `.contentcontainer`, `article`, or other wrappers
   - Inspect `<strong>` tags - party info is often there

2. **Test CSS selectors** - make sure they select the right elements
   - Try selectors in Playwright's evaluate function first
   - Count how many elements match (should match councillor count)

3. **Check for table headers** - often need to skip with SkipCouncillorException

4. **Handle vacancies** - check for "vacant", "vacancy" in text

5. **Verify required fields** - name, party, division, url, identifier must all exist

6. **Test with one council first** before running all

7. **ALWAYS validate JSON output** after running scraper
   - Read sample JSON files from `data/[CODE]/Councillors/json/`
   - Check that name, party, division are correct
   - Verify email is captured (if available)
   - Ensure photo_url is absolute URL, not base64 placeholder
   - Look for name cleaning issues (e.g., "CllrName" instead of "Name")

### Using Playwright MCP to Inspect Websites

**IMPORTANT**: Use the Playwright MCP to visit websites and inspect their structure. This is ESSENTIAL for debugging scrapers. If you don't have it, see "Before you start" at the top of this skill: ask for it to be installed rather than working from fetched HTML.

**When to use Playwright**:
- **Always** when working on Custom HTML scrapers (HTMLCouncillorScraper, PagedHTMLCouncillorScraper)
- When a scraper is failing and you need to verify the current website structure
- When CSS selectors need to be updated
- When checking if a website has changed its CMS
- When verifying `base_url` is still correct
- When you need to see what councillor data is actually available on the page

**How to use Playwright**:
1. Navigate to the council's website using the `base_url` from the scraper
2. Take screenshots to see the current page structure
3. Inspect the HTML to find correct CSS selectors
4. Check for pagination elements if using PagedHTMLCouncillorScraper
5. Verify councillor information is present and accessible

**Example workflow**:
```
1. Read scraper file to get base_url
2. Use Playwright to navigate to base_url
3. Take screenshot to see current page
4. Inspect HTML structure for councillor listings
5. Identify correct CSS selectors for containers and individual councillors
6. Update scraper with correct selectors
7. Test the scraper
```

Playwright is especially valuable because council websites change frequently, and visual inspection helps quickly identify what changed.

### Councillor Objects

All scrapers must create `CouncillorBase` objects:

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

### Common Issues & Fixes

1. **Website structure changed**
   - Update CSS selectors in `list_page`
   - Check if site moved to different CMS (CMIS ↔ ModGov)
   - Verify `base_url` is still correct
   - Party/name/ward selectors might have changed - use Playwright to inspect
   - Check container classes (`.contentcontainer`, `article`, etc.)

2. **Scraper disabled**
   - Check for `disabled = True` in class
   - Remove or set to `False` if site is working again

3. **Skipping councillors**
   - Use `SkipCouncillorException` for non-councillor rows or unwanted entries
   ```python
   from lgsf.councillors import SkipCouncillorException

   if should_skip:
       raise SkipCouncillorException("Reason")
   ```

4. **ModGov API not working**
   - Check if `mgWebService.asmx?WSDL` returns XML
   - Fall back to HTMLCouncillorScraper if API is disabled

5. **Site moved to ModernGov**
   - When using Playwright, look for these telltale signs:
     - URLs containing `mgMemberIndex.aspx` or `uuCoverPage.aspx`
     - Links to pages like `mgUserInfo.aspx?UID=...`
     - Check page source for `mg*.asmx` references
   - Change scraper from HTML-based to `ModGovCouncillorScraper`
   - Extract correct `base_url` from the councillor listing URL

6. **Missing required fields**
   - All councillors need: url, identifier, name, party, division
   - Extract from HTML or use sensible defaults

7. **Emails returning null but visible in browser**
   - Council likely uses **Cloudflare Email Protection**
   - Look for `<span class="__cf_email__" data-cfemail="...">` in the raw HTML
   - Copy the `decode_cfemail` function from ERW or SAY scraper
   - Update email extraction to decode the `data-cfemail` attribute
   - **DO NOT** add `extra_headers` - the default `wreq` library handles Cloudflare fine
   - See "Handling Cloudflare Email Protection" section above for full example

8. **`CERTIFICATE_VERIFY_FAILED` / SSL errors / `list index out of range` from empty body**
   - The council site has an expired, self-signed, or otherwise untrusted cert
   - **FIRST** try setting `verify_requests = False` on the scraper class — this is the preferred fix:
     ```python
     class Scraper(HTMLCouncillorScraper):
         verify_requests = False
         ...
     ```
   - We're scraping read-only public data, so MITM risk is acceptable; disabling cert verification is fine
   - **ONLY switch to `http_lib = "requests"` if `verify_requests = False` doesn't resolve the issue**
     (e.g. the failure is something other than a cert problem, or `requests` is needed for some other reason)
   - Switching to `requests` loses wreq's browser-emulation and can trigger bot detection — it should be a last resort
   - If you do find a case where `verify_requests = False` is insufficient, report back to the human so we can investigate why

9. **JS challenge or Lambda IP blocking (TCP timeout / Incapsula / Cloudflare)**
   - **Signs**: TCP `Connection timed out` from Lambda, Incapsula 212-byte stub (`_Incapsula_Resource` in body), Cloudflare "Just a moment..." challenge (403), or `use_proxy = True` scraper now failing with proxy 502/407
   - **Step 1 — for `use_proxy = True` scrapers**: First try removing `use_proxy = True`. `wreq`'s Firefox TLS fingerprint bypasses many WAFs natively without a proxy. Only add playwright if wreq alone still fails.
   - **Step 2 — add `http_lib = "playwright"`**:
     ```python
     class Scraper(ModGovCouncillorScraper):
         http_lib = "playwright"
     ```
   - Playwright runs headless Chromium in a background thread (safe in Lambda's asyncio environment). It executes Incapsula/Cloudflare JS challenges in a real browser, bypassing them automatically.
   - For `text/xml` responses (ModGov ASMX endpoints): the client automatically uses `response.body()` for raw XML — no extra scraper code needed beyond setting `http_lib`.
   - For HTML responses: uses `page.content()` for the JS-rendered DOM.
   - Works for both `ModGovCouncillorScraper` and `HTMLCouncillorScraper` subclasses.
   - Playwright is already deployed in the Lambda container image — no infrastructure changes needed.

## Photo Extraction — Try EXTREMELY Hard

Finding councillor photos is **HIGH PRIORITY**. It is **VERY RARE** that a council genuinely does not publish photos. Before concluding photos are unavailable, exhaust every option below.

**Never conclude "no photos" unless all of the following checks come up empty across at least 3 individual councillor detail pages.**

1. **Always prefer `data-src` over `src`** — many councils lazy-load images and `src` is a base64 placeholder:
   ```python
   img_src = image.get("data-src") or image.get("src")
   ```

2. **Try many selectors** — work through all of these before giving up:
   - `img.image--feature`, `img.profile-image`, `img.councillor-photo`, `img.member-photo`
   - `article img`, `.contentcontainer img`, `.profile img`, `.banner-wrapper img`
   - `.mgUserInfo img`, `.memberDetailsContact img`, `.asset-contents img`
   - `img[alt*="photo" i]`, `img[alt*="profile" i]`, `img[alt*="councillor" i]`
   - Any `<img>` on the individual councillor detail page that isn't a logo or icon

3. **Check the detail page, not just the list page** — photos are almost always on individual councillor pages. If the list page has no photos, fetch a sample detail page and look there.

4. **For ModGov scrapers** — the XML includes `<photobigurl>`. The base class already captures it. If photos are missing, save a raw XML file and check whether `<photobigurl>` is empty or missing in the response.

5. **Never save `data:` base64 URLs** — these are loading placeholders, not real photos:
   ```python
   if img_src and not img_src.startswith("data:"):
       councillor.photo_url = urljoin(self.base_url, img_src)
   ```

6. **Always use `urljoin` for relative URLs** — never string-concatenate.

Only after all of the above fail across multiple councillors may you conclude the site doesn't publish photos — and note it explicitly with evidence in any PR.

## CRITICAL RULE: Never Disable Scrapers

**YOU MUST NEVER SET `disabled = True` ON A SCRAPER.**

Only humans can make the decision to disable a scraper. If you cannot fix a scraper after trying multiple approaches:

1. **Try hard first**: Attempt multiple fixes:
   - Check for different scraper types (maybe it switched from HTML to ModGov?)
   - Try different CSS selectors
   - Verify the URL is correct
   - Check if the site structure changed completely
   - Look for alternative data sources on the same site

2. **If you truly cannot fix it**: Report to the human with:
   - Council code and name
   - Short summary of what you tried (3-5 bullet points maximum)
   - What the current blocker is
   - Then **STOP** - do not disable the scraper

3. **Learn from humans**: When a human fixes it, say:
   ```
   "Thanks for fixing that! Would you like to add this solution pattern to the skill
   so I can handle similar cases in the future? You can add it to the
   `.claude/skills/lgsf-scraper/SKILL.md` file in this repository under a 'Common Fix Patterns' section."
   ```

**Example report format**:
```
Cannot fix scraper: ABC (Example Council)

Tried:
- Updated CSS selectors after inspecting with Playwright
- Tested ModGov API endpoint - returns 404
- Checked if site moved to CMIS - no CMIS URLs found
- Verified base_url loads correctly but no councillor data visible

Blocker: Website appears to have moved to a new platform with JavaScript rendering
```

Then stop and wait for human guidance.

## Discovering Broken Scrapers

To find scrapers that need fixing, fetch the failing scrapers list:

**URL**: `https://democracyclub.github.io/lgsf-dashboard/api/failing.json`

This JSON file:
- Updates daily with the last run of all scrapers
- Contains ONLY scrapers that failed
- Includes error messages and council codes

Use this to proactively find scrapers to fix or when asked to "fix broken scrapers".

## Diagnostic Workflow

When fixing a broken scraper:

1. **Identify the council**: Get the 3-letter code (e.g., ECA, KIR)
   - Or fetch from `https://democracyclub.github.io/lgsf-dashboard/api/failing.json` to see all failing scrapers
2. **Read the scraper**: Check `scrapers/[CODE]/councillors.py` and `metadata.json`
3. **RUN THE SCRAPER FIRST**: Test with `-v` flag to see the actual error
   - This shows you exactly what's failing
   - Don't guess what might be wrong - see the real error message
   - Example: `uv run manage.py councillors --council [CODE] -v`
4. **Check recent commits**: Look at git history for context (if needed)
5. **Use Playwright to visit the website**: Navigate to `base_url` and inspect the current page
   - Take screenshots to see the layout
   - Inspect HTML structure and CSS selectors
   - Verify councillor data is present
   - Check for any CMS changes
6. **Identify the CMS**: Is it CMIS, ModGov, or custom HTML?
7. **Fix the issue**: Update selectors, URL, or scraper class based on error and Playwright inspection
   - **NEVER modify `lgsf/` directory files** (see CRITICAL HARD RULE above)
   - Override methods in the scraper if base class has bugs
   - Report base class bugs to human
8. **Test**: Re-run to verify it works
9. **Report to human**: Summarize what was fixed and ask them to commit
10. **If cannot fix**: Report to human following the CRITICAL RULE above

**IMPORTANT: Never make git commits yourself**
- After fixing a scraper, report to the human what was done
- Ask them to make the commit
- Provide a clear summary of changes for their commit message

## Optional Class Attributes
- `tags = [...]` - List of tags for categorizing scrapers
- `disabled = True/False` - Disable scraper if site is broken
- `base_url` - Required for all scrapers

## File Locations
- Scraper code: `scrapers/[COUNCIL_CODE]/councillors.py`
- Metadata (contains base_url and CMS type): `scrapers/[COUNCIL_CODE]/metadata.json`
- Output data: `data/[CODE]/Councillors/raw/` and `data/[CODE]/Councillors/json/`
- Main entry point: `manage.py`

## Understanding metadata.json
Each council scraper has a `metadata.json` file containing:
- `services.councillors.base_url`: The base URL for the scraper
- `services.councillors.cms_type`: The CMS type (e.g., "ModernGov", "CMIS", "Custom HTML")
- `everyelectiion_data`: Council information (name, codes, etc.)

The framework automatically loads `base_url` from metadata.json, so you often don't need to set it in the scraper class. However, you should update `metadata.json` when the URL or CMS type changes.

## Real World Example: MOL (Mole Valley)

This was a scraper with party extraction failing. Here's how it was fixed:

**Error**: `AssertionError: No Party for cllr-paul-potter` - party field was empty

**Investigation using Playwright**:
1. Navigated to councillor page with Playwright
2. Found party was in `<strong>` tags, not `<p>` tags
3. Used evaluate function to check: `soup.select("strong")` showed:
   - Index 0: "Ward: Brockham, Betchworth..."
   - Index 1: "Liberal Democrat Member" ← This is the party!

**Fixes applied**:
```python
# OLD (wrong selector):
party = soup.select(".contentcontainer p")[1].get_text(strip=True)

# NEW (correct selector):
party = soup.select("strong")[1].get_text(strip=True).replace(" Member", "").strip()
```

**Additional issues found during validation**:
- Name: "CllrAbhiram Magesh" → Added `.replace("Councillor ", "")` and `.replace("Cllr", "")` for all variations
- Photo: Was base64 placeholder → Added `data-src` checking for lazy-loaded images
- Email: Some councillors had no email → Made it optional

**Result**: 39 councillors with correct name, party, division, email, and photo URLs

**Key lesson**: Always use Playwright to inspect real page structure AND validate JSON output!

## Real World Example: SAY (South Ayrshire) - Cloudflare Email Protection

This scraper was failing because emails were protected by Cloudflare and not being captured.

**Error**: `'NoneType' object has no attribute 'get_text'` - attempting to get email text from None

**Investigation**:
1. Playwright showed emails were visible in browser: `Kenneth.Bell@south-ayrshire.gov.uk`
2. `requests` library was NOT seeing the emails in HTML - they returned null
3. Found `email-decode.min.js` in network requests → **Cloudflare Email Protection**
4. Checked raw HTML: Found `<span class="__cf_email__" data-cfemail="4e2b3d...">`

**Root cause**: Cloudflare obfuscates emails with XOR encryption to prevent spam bots. The emails are decoded by JavaScript, so BeautifulSoup never sees them.

**Solution applied**:
```python
# Added decode function from ERW scraper
def decode_cfemail(hexstr: str) -> str:
    data = bytes.fromhex(hexstr)
    key = data[0]
    return bytes(b ^ key for b in data[1:]).decode("utf-8")

# Updated email extraction
cf_email = soup.select_one("span.__cf_email__")
if cf_email and cf_email.get("data-cfemail"):
    councillor.email = decode_cfemail(cf_email["data-cfemail"])
```

**What NOT to do**:
- ❌ Don't add `extra_headers` - won't help with Cloudflare when using default `wreq`
- ❌ Don't try to use browser headers - `wreq` handles it fine already

**Result**: All 28 councillors with correct emails captured (100% success rate)

**Key lesson**: When emails are visible in browser but return null in scraper, check for Cloudflare email protection (`__cf_email__` class). Copy the decoder from ERW/SAY scrapers.

## Testing & Validation Workflow

Always test changes with:
```bash
uv run manage.py councillors --council [CODE] -v
```

**Step 1: Check the scraper runs**
- No crashes or exceptions
- Councillor count and wards agree with the council's seats (see "Checking a scrape against the council's seats" below) — a scraper is NOT fixed while that check shows an unexplained `PROBLEM` or `EXPLAIN`

**Step 2: Validate JSON output with --report flag** (CRITICAL - don't skip this!)
```bash
# Use the --report flag to see a Rich table of scraped data
uv run manage.py councillors --council [CODE] --report
```

This displays a formatted table with:
- Name
- Ward
- Party
- Email
- Photo URL
- Total count

**IMPORTANT**: Use the --report flag instead of grep/cat/head commands to inspect the data. The report gives you everything you need to see in one view.

Check the report output for:
- ✅ `raw_name`: Clean, no "Councillor" or "Cllr" prefix, no missing spaces
- ✅ `raw_party`: Correct party names, no "Member" suffix
- ✅ `raw_division`: Ward/division names present
- ✅ `email`: Captured when available (N/A is okay if not published)
- ✅ `photo_url`: Absolute URL starting with http/https. **None should be rare** — if many councillors are missing photos, investigate before accepting it (see "Photo Extraction" section)

### Checking a scrape against the council's seats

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

**Step 3: Run code formatting**
```bash
./scripts/code-format.sh
```

**Step 4: Report to human**
- Summarize what was fixed
- Mention the total councillor count from the report
- Ask them to commit

## PR Comment Rule: Post a Data Report on Every PR Push

**Whenever you make OR update a scraper PR, post the latest data report as a NEW comment on the PR — don't just leave the original report in the PR body.**

This applies to:
- New PRs (post a comment in addition to including the report in the body)
- Force-pushes that change scraping behaviour
- Follow-up commits added to an open PR (e.g. a selector fix on top of an existing fix)

**Why:** The PR body is frozen at PR creation. When new commits change what gets scraped (e.g. a photo selector that was reporting 0 photos gets fixed to 21), the body still says 0. Comments build a visible history of how the scrape output has changed across pushes — the user can see deltas over time.

**How to apply:**
- After pushing, generate a fresh scrape report (`--report` flag) and count councillors / emails / photos from the JSON output
- Post it as `gh pr comment <PR> --repo DemocracyClub/LGSF --body "..."`
- Reference the commit SHA the report was generated from
- If counts changed from the previous comment/body, call out the delta explicitly (e.g. "photos: 0 → 21")
- Do NOT edit the PR body — the body is the historical record; comments add to it

Example comment body:
```markdown
## Re-scrape after <commit-sha>

<brief context — what changed in this push>

| Metric | Count |
|--------|-------|
| Councillors found | 21 |
| With email address | 21 |
| With photo | 21 |

<call out any deltas vs the previous report, if relevant>
```
