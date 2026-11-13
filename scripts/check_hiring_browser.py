"""Browser presentation/security regression using explicitly synthetic API fixtures.

Native database behavior is checked separately by demo.hiring.run on Linux.
"""

import json
import os

from playwright.sync_api import expect, sync_playwright


def main() -> None:
    base = os.environ.get("SMPL_TEST_BASE_URL", "http://127.0.0.1:18080")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1280, "height": 900})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        state = {
            "state": "offline",
            "live": False,
            "deletionVerified": True,
            "reportMode": "recording",
            "report": {
                "run_id": "browser-fixture",
                "commit": "a" * 40,
                "amount": "140.25",
                "status": "passed",
                "started_at": "2026-11-13T09:00:00Z",
                "services": {"postgres": "PostgreSQL fixture", "redis": "7 fixture"},
                "steps": [
                    {
                        "title": "Fixture preserve",
                        "database": "PostgreSQL",
                        "decision": "preserve",
                        "values": [
                            {
                                "tenant": 1,
                                "cache": "200",
                                "origin": "200",
                                "matches": True,
                            }
                        ],
                    },
                    {
                        "title": "<img src=x onerror=alert(1)>",
                        "database": "SQL Server",
                        "capture": "Scripted replay fixture",
                        "decision": "invalidate",
                        "cache_value": None,
                        "origin_value": "261.25",
                    },
                ],
            },
        }
        page.route("**/api/hiring", lambda route: route.fulfill(json=state))
        response = page.goto(base + "/hiring/")
        assert response.status == 200
        assert "script-src 'self'" in response.headers["content-security-policy"]
        expect(page.locator("#notice")).to_contain_text(
            "Saved evidence — not a live run"
        )
        expect(page.locator("#step-title")).to_have_text("<img src=x onerror=alert(1)>")
        assert page.locator("#step-title img").count() == 0
        expect(page.locator("#step")).to_contain_text(
            "withheld — no cached value served"
        )
        page.locator("#previous").click()
        expect(page.locator("#step table")).to_contain_text("200")
        with page.expect_download() as download:
            page.locator("#download").click()
        with open(download.value.path(), encoding="utf-8") as handle:
            assert json.load(handle)["run_id"] == "browser-fixture"
        page.locator("summary").click()
        page.locator("#start").click()
        expect(page.locator("#notice")).to_have_text("Enter your presenter key first.")
        expect(page.locator("#key")).to_be_focused()
        page.locator("#key").fill("fixture-key")
        page.locator("#forget").click()
        expect(page.locator("#key")).to_have_value("")
        assert page.evaluate("Object.keys(localStorage).length") == 0
        page.set_viewport_size({"width": 390, "height": 844})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        assert not errors, errors
        browser.close()
    print(
        "Hiring browser checks passed: recorded/live label, refusal, navigation, export, XSS, key handling and mobile layout (fixture data)."
    )


if __name__ == "__main__":
    main()
