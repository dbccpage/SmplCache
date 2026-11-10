"""Real Chromium smoke against the built, running demo (no mocked API or DOM)."""

import os

from playwright.sync_api import expect, sync_playwright


def main() -> None:
    base = os.environ.get("SMPL_TEST_BASE_URL", "http://127.0.0.1:18080")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        errors: list[str] = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        response = page.goto(base + "/")
        assert response is not None and response.status == 200
        assert "content-security-policy" in response.headers
        page.locator("#c2").click()
        expect(page.locator("#c2")).to_have_attribute("aria-pressed", "true")
        # North America: $26,517 non-Acme + $575 Acme + $25 order delta.
        expect(page.locator("#rows")).to_contain_text("27,117.00")
        expect(page.locator("#rows")).to_contain_text("21,602.00")
        page.reload()
        expect(page.locator("#c2")).to_have_attribute("aria-pressed", "true")
        page.locator("#reset").click()
        expect(page.locator("#ours")).to_contain_text("no change yet")

        with page.expect_response(
            lambda r: r.url.endswith("/api/runs"), timeout=60000
        ) as run_response:
            page.goto(base + "/lab/")
        result = run_response.value
        assert result.status == 200
        trace = result.json()
        assert trace["boundaries"] and all(
            b["oracle_match"] for b in trace["boundaries"]
        )
        step = page.locator("#btn-step-next")
        expect(step).to_be_enabled(timeout=30000)
        step.click()
        expect(page.locator("body")).to_contain_text("0 mismatches")
        # HTTP security boundaries on the same deployed image.
        assert page.request.get(base + "/api/docs").status == 404
        assert page.request.post(base + "/api/tuning", data={}).status == 503
        assert not errors, errors
        browser.close()
    print(
        "Chromium E2E passed: navigation, replay URL, reset, live API/oracle, step, security."
    )


if __name__ == "__main__":
    main()
