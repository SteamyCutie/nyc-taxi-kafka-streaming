"""Capture the actual populated dashboard; run with Playwright and Chromium installed."""
from pathlib import Path

from playwright.sync_api import sync_playwright

from dashboards.setup import BASE, CHARTS, api, provision


def main():
    dash_id, session = provision()
    cards = api("GET", f"dashboard/{dash_id}", session=session)["dashcards"]
    assert len(cards) == 3
    for c in cards:
        result = api("POST", f"card/{c['card_id']}/query", {"parameters": []}, session)
        assert result.get("status") == "completed" and result["data"]["rows"], c["card"]["name"]
    target = Path("dashboards/screenshots")
    target.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", args=["--no-sandbox"])
        page = browser.new_page(viewport={"width": 1600, "height": 1150}, device_scale_factor=1)
        page.context.add_cookies([{"name": "metabase.SESSION", "value": session, "url": BASE}])
        page.goto(f"{BASE}/dashboard/{dash_id}#refresh=60&fullscreen", wait_until="domcontentloaded")
        print("Dashboard URL", page.url, flush=True)
        for name, *_ in CHARTS:
            page.get_by_text(name, exact=True).last.wait_for(timeout=90000)
        page.wait_for_function("""() => [...document.querySelectorAll('[data-testid="dashcard"]')].filter(
            card => [...card.querySelectorAll('canvas, svg')].some(el => el.getBoundingClientRect().width > 120)
        ).length === 3""", timeout=90000)
        page.wait_for_timeout(1800)
        page.screenshot(path=str(target / "taxi-activity.png"), full_page=True)
        page.get_by_text("Trip distance distribution", exact=True).last.locator(
            "xpath=ancestor::*[@data-testid='dashcard'][1]").screenshot(path=str(target / "trip-distance.png"))
        browser.close()


if __name__ == "__main__":
    main()
