"""Private, static operational dashboard; escaped aggregate data only, no network."""

from html import escape
from pathlib import Path
from tempfile import NamedTemporaryFile


def _value(value: object) -> str:
    if value is None:
        return "Unknown"
    if isinstance(value, dict) and set(value) == {"numerator", "denominator"}:
        return escape(f"{value['numerator']}/{value['denominator']}")
    return escape(str(value))


def _rows(values: dict) -> str:
    return (
        "".join(
            f"<tr><th>{_value(key.replace('_', ' ').title())}</th><td>{_value(value)}</td></tr>"
            for key, value in values.items()
        )
        or '<tr><td colspan="2">No recorded data</td></tr>'
    )


def _table(title: str, values: dict) -> str:
    return f"<section><h2>{escape(title)}</h2><table>{_rows(values)}</table></section>"


def render(report: dict) -> str:
    metrics = report.get("telemetry", {})
    financial = report.get("financial", {})
    anomaly = report.get("anomaly", {})
    items = anomaly.get("metrics", {})
    anomaly_rows = (
        "".join(
            f"<tr><th>{_value(name.replace('_', ' ').title())}</th>"
            f"<td>{_value(item.get('value'))} {_value(item.get('unit'))}</td>"
            f"<td>{_value(item.get('baseline_samples'))}</td><td>{_value(item.get('status'))}</td></tr>"
            for name, item in items.items()
        )
        or '<tr><td colspan="4">No verified analysis for this cycle</td></tr>'
    )
    case_counts = report.get("cases", {})
    state = report.get("stages", {})
    cards = [
        ("Pipeline", report.get("pipeline", "UNKNOWN")),
        ("Verified obligations", financial.get("obligations")),
        ("Exception obligations", financial.get("exception_obligations")),
        ("Open cases", case_counts.get("open")),
        (
            "Detected anomalies",
            anomaly.get("summary", {}).get("ANOMALY", 0)
            if "ANOMALY" in anomaly.get("summary", {})
            or "WITHIN_POLICY" in anomaly.get("summary", {})
            else None,
        ),
    ]
    card_html = "".join(
        f"<article><p>{escape(label)}</p><strong>{_value(value)}</strong></article>"
        for label, value in cards
    )
    panels = "".join(
        _table(title, values)
        for title, values in (
            ("Verified publication", financial),
            ("Host and pipeline telemetry", metrics),
            ("Financial case status", case_counts.get("states", {})),
            ("Case ownership", case_counts.get("teams", {})),
            ("Active monitoring alerts", report.get("alerts", {})),
            ("Investigation status", report.get("rca", {})),
            ("Recovery plans", report.get("recovery", {})),
            ("Workflow execution", state),
        )
    )
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy"
 content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>MEC360 Operations</title>
<style>
:root{{color-scheme:light;
--ink:#182a32;
--muted:#536772;
--line:#dbe4e7;
--accent:#17685d}}
*{{box-sizing:border-box}}
body{{margin:0;
background:#f2f6f5;
color:var(--ink);
font:14px/1.5 -apple-system,BlinkMacSystemFont,Segoe UI,sans-serif}}
main{{max-width:1280px;
margin:auto;
padding:30px}}
header{{display:flex;
justify-content:space-between;
align-items:flex-end;
gap:16px;
margin-bottom:26px}}
h1{{margin:0;
font-size:30px;
letter-spacing:-1px}}
p{{margin:0;
color:var(--muted)}}
.meta{{text-align:right}}
.cards{{display:grid;
grid-template-columns:repeat(auto-fit,minmax(165px,1fr));
gap:12px;
margin-bottom:22px}}
article,section{{background:white;
border:1px solid var(--line);
border-radius:9px;
padding:17px;
min-width:0}}
article strong{{display:block;
font-size:24px;
color:var(--accent);
margin-top:8px;
overflow-wrap:anywhere}}
.panels{{display:grid;
grid-template-columns:repeat(auto-fit,minmax(min(100%,340px),1fr));
gap:14px}}
h2{{font-size:16px;
margin:0 0 12px}}
table{{width:100%;
border-collapse:collapse}}
th,td{{text-align:left;
padding:8px 4px;
border-bottom:1px solid #edf1f1;
overflow-wrap:anywhere;
vertical-align:top}}
th{{font-weight:500;
color:#536772}}
td{{font-variant-numeric:tabular-nums}}
.wide{{grid-column:1/-1;
overflow:auto}}
.notice{{border-left:3px solid var(--accent);
padding:10px 13px;
margin-bottom:20px;
background:#e8f2ee}}
@media(max-width:550px){{main{{padding:16px}}
header{{display:block}}
.meta{{text-align:left;
margin-top:8px}}
}}

</style>
</head>
<body>
<main>
<header>
<div>
<h1>MEC360 Operations</h1>
<p>Financial controls and operational health</p>
</div>
<div class="meta">
<strong>Business date {_value(report.get("business_date"))}</strong>
<p>Generated {_value(report.get("generated_at"))} UTC</p>
</div>
</header>
<div class="notice">Mode: {_value(report.get("mode"))}.
This is a saved local snapshot, not a live dashboard. Refresh through the operations workflow.
Unknown or unavailable evidence is not treated as healthy.</div>
<div class="cards">{card_html}</div>
<div class="panels">{panels}<section class="wide">
<h2>Statistical analysis</h2>
<table>
<thead>
<tr>
<th>Metric</th>
<th>Current</th>
<th>Baseline days</th>
<th>Status</th>
</tr>
</thead>
<tbody>{anomaly_rows}</tbody>
</table>
</section>
</div>
</main>
</body>
</html>"""


def write_private(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as handle:
            temporary = Path(handle.name)
            handle.write(content)
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
