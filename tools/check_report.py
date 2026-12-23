"""Optional offline headless layout and interaction check against an installed Chrome."""

from pathlib import Path

from playwright.sync_api import sync_playwright

with sync_playwright() as p:
    browser = p.chromium.launch(
        channel="chrome", headless=True, timeout=20000, args=["--disable-background-networking"]
    )
    for width, height in [(375, 812), (1366, 900)]:
        page = browser.new_page(viewport={"width": width, "height": height})
        page.route("https://**", lambda route: route.abort())
        page.route("http://**", lambda route: route.abort())
        page.goto(Path("private/demo/watchlist.html").resolve().as_uri())
        assert page.locator("article:visible").count() == 3
        page.locator("#order").select_option("price")
        assert page.locator("article h2").first.inner_text() == "DEMO"
        page.locator("input").fill("demo")
        assert page.locator("article:visible").count() == 1
        page.get_by_text("Inspect DEMO", exact=True).click()
        assert page.locator("table:visible").count() == 2
        assert page.evaluate("document.documentElement.scrollWidth<=innerWidth")
        page.locator("input").fill("")
        page.locator("#filter").select_option(label="Insufficient evidence")
        assert page.locator("article:visible").count() == 2
        page.locator("#filter").select_option(index=0)
        page.screenshot(path=f"private/demo/check-{width}.png")
        report = Path("private/research/watchlist.html")
        if report.exists():
            page.goto(report.resolve().as_uri())
            assert page.locator("article:visible").count() == 3
            assert page.get_by_text("Separate method required", exact=True).last.is_visible()
            for name in ["COST", "MSFT"]:
                page.get_by_text(f"Inspect {name}", exact=True).click()
            summaries = page.get_by_text("Compare SEC tags and statement amounts", exact=True)
            assert summaries.count() == 4
            for item in summaries.all():
                item.click()
            assert page.locator("td:visible", has_text="Pass").count() == 48
            assert page.evaluate("document.documentElement.scrollWidth<=innerWidth")
            page.evaluate("window.scrollTo(0,0)")
            page.screenshot(path=f"private/research/check-{width}.png")
            print(width, "historical report OK")
        print(width, "demo OK")
    browser.close()
