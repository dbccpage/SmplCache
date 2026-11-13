"""Export a real run as a self-contained, explicitly recorded HTML walkthrough."""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path
from typing import Any


def export_report(report: dict[str, Any]) -> str:
    def escaped(value: Any) -> str:
        return html.escape(str(value), quote=True)

    sections = []
    for index, step in enumerate(report["steps"], 1):
        facts = json.dumps(step, indent=2, ensure_ascii=False)
        display = ""
        if step.get("sql"):
            display += f'<pre class="sql">{escaped(step["sql"])}</pre>'
        if step.get("values"):
            display += "<table><tr><th>Tenant</th><th>Cached answer</th><th>Independent SQL</th></tr>"
            for value in step["values"]:
                display += f'<tr><td>{escaped(value["tenant"])}</td><td>{escaped(value["cache"])}</td><td>{escaped(value["origin"])}</td></tr>'
            display += "</table>"
        for key, label in {
            "cache_value": "Cached answer",
            "cached_value": "Cached answer",
            "origin_value": "Independent SQL",
            "authorized_origin_value": "Origin fallback",
            "reason": "Reason",
            "generation": "Generation",
            "offset": "WAL boundary",
            "oracle_queries": "Independent verification queries",
        }.items():
            if key in step:
                value = (
                    "Withheld — no cached value served"
                    if step[key] is None
                    else step[key]
                )
                display += f"<p><strong>{escaped(label)}:</strong> {escaped(value)}</p>"
        sections.append(
            f'<section><p class="eyebrow">STEP {index} / {len(report["steps"])}</p>'
            f'<h2>{escaped(step["title"])}</h2>'
            f'<p>{escaped(step["database"])} · {escaped(step.get("decision", "verified"))}</p>'
            f"{display}<details><summary>Inspect full evidence</summary><pre>{escaped(facts)}</pre></details></section>"
        )
    return (
        '<!doctype html><html lang="en"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        "<title>SmplCache — recorded database walkthrough</title>"
        "<style>body{background:#101418;color:#edf0f2;font:16px/1.6 system-ui;margin:0}"
        "main{max-width:960px;margin:auto;padding:32px}h1{font-size:42px;line-height:1.1}"
        "section{border:1px solid #34414c;background:#192027;padding:24px;margin:24px 0;border-radius:12px}"
        ".eyebrow{color:#ade3bd;font:13px monospace}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.5 monospace}"
        "table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:12px;border-bottom:1px solid #34414c}"
        ".sql{background:#101418;padding:16px;border-left:3px solid #ade3bd}details{margin-top:24px;color:#a7b6c2}summary{cursor:pointer}"
        "button{padding:10px 18px;margin-right:10px;background:#26333d;color:white;border:1px solid #52616d;border-radius:5px}"
        "nav{position:sticky;top:0;padding:15px;background:#101418}footer{font-size:13px;color:#a7b6c2}</style>"
        '<main><p class="eyebrow">RECORDED EVIDENCE — NO LIVE DATABASE CONNECTION</p>'
        "<h1>Inside a correct cache</h1>"
        f'<p>Recorded {escaped(report["started_at"])} · {escaped(report["status"])} · Amount {escaped(report["amount"])}</p>'
        f'<p>Source commit <code>{escaped(report["commit"])}</code></p>'
        "<p>PostgreSQL WAL → production worker → Redis. SQL Server uses real T-SQL with scripted event replay, not native CDC.</p>"
        '<nav><button id="previous">Previous</button><button id="next">Next</button><button id="all">Show all</button></nav>'
        + "".join(sections)
        + "<footer><p>Synthetic workload; no competitive throughput claim. Independent SQL verification adds database queries. "
        "The recovery case injects a publication exception, not an OS crash.</p>"
        f'<p>Run {escaped(report["run_id"])}</p></footer></main>'
        '<script>const sections=[...document.querySelectorAll("section")];let i=0;'
        'function show(){sections.forEach((s,n)=>s.hidden=n!==i);document.getElementById("previous").disabled=i===0;'
        'document.getElementById("next").disabled=i===sections.length-1;}'
        'document.getElementById("previous").onclick=()=>{i=Math.max(0,i-1);show()};'
        'document.getElementById("next").onclick=()=>{i=Math.min(sections.length-1,i+1);show()};'
        'document.getElementById("all").onclick=()=>sections.forEach(s=>s.hidden=false);show();</script></html>'
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.report.stat().st_size > 256 * 1024:
        parser.error("Report exceeds 256 KiB")
    report = json.loads(args.report.read_text(encoding="utf-8"))
    args.output.write_text(export_report(report), encoding="utf-8")


if __name__ == "__main__":
    main()
