"""Reproduce planning arithmetic; all inputs are assumptions, not actual accounts."""

import json
from pathlib import Path


def model():
    costs = {
        "hosting": (7, 50),
        "domain_dns": (2, 5),
        "ci": (25, 150),
        "benchmark_compute": (100, 1000),
        "monitoring": (25, 150),
        "legal_ip_reserve": (300, 2000),
        "books_insurance": (150, 600),
        "commercial_operator": (1000, 7000),
        "founder_draw": (3000, 8000),
        "engineering_contractor": (0, 12000),
    }
    burn = {
        k: sum(v[i] for v in costs.values()) for i, k in enumerate(("lean", "funded"))
    }
    setup = {"lean": 4000, "funded": 15000}
    scenarios = {
        "conservative": {
            "partners": [1, 2, 3, 4],
            "qualified": [2, 4, 6, 10],
            "audits": [0, 0, 1, 2],
            "licenses": [0, 0, 0, 1],
        },
        "base": {
            "partners": [2, 4, 6, 10],
            "qualified": [3, 6, 9, 15],
            "audits": [0, 1, 2, 5],
            "licenses": [0, 0, 0, 3],
        },
        "upside": {
            "partners": [3, 6, 10, 20],
            "qualified": [4, 8, 16, 32],
            "audits": [1, 2, 4, 8],
            "licenses": [0, 1, 2, 8],
        },
    }
    rows = []
    for scenario, counts in scenarios.items():
        prev_licenses = license_months = 0
        for i, months in enumerate((1, 2, 3, 6)):
            delta_months = months - ((1, 2, 3, 6)[i - 1] if i else 0)
            # New licenses activate at the endpoint; pre-existing ones accrue
            # for the intervening months. This is an explicit timing convention.
            license_months += prev_licenses * delta_months
            cash = counts["audits"][i] * 5000 + counts["licenses"][i] * 12000
            row = {
                "scenario": scenario,
                "day": months * 30,
                **{k: v[i] for k, v in counts.items()},
                "cash_collected": cash,
                "recognized_revenue": counts["audits"][i] * 5000
                + license_months * 1000,
                "contracted_arr": counts["licenses"][i] * 12000,
            }
            for operating in burn:
                row[operating + "_cash_spend"] = (
                    setup[operating] + burn[operating] * months
                )
                row[operating + "_net_cash_before_financing"] = (
                    cash - row[operating + "_cash_spend"]
                )
            rows.append(row)
            prev_licenses = counts["licenses"][i]
    assert burn == {"lean": 4609, "funded": 30955}
    assert (
        next(r for r in rows if r["scenario"] == "base" and r["day"] == 180)[
            "cash_collected"
        ]
        == 61000
    )
    return {
        "currency": "USD",
        "basis": "planning assumptions, 30-day months, no actual sales data",
        "monthly_costs_lean_funded": costs,
        "monthly_burn": burn,
        "setup": setup,
        "rows": rows,
    }


if __name__ == "__main__":
    output = model()
    Path(__file__).with_name("financial-model.json").write_text(
        json.dumps(output, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(output, indent=2))
