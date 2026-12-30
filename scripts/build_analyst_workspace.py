"""Provision a separate Metabase analyst workspace without altering existing dashboards."""

import argparse
import copy
import json
from getpass import getpass
from pathlib import Path

import httpx
from build_dashboard import (
    BASE_URL,
    DATABASE_ID,
    FINDINGS,
    ORDERS,
    PREFIX,
    RCA,
    date_filter,
    questions,
    request,
)

from mec360.analyst_bridge import CONNECTION, DATABASE, ROLE, password
from mec360.cloud import ensure_billing_disabled

ROOT = "MEC360 Analyst Workspace"
DATE = "mec360_analyst_date"
OBLIGATION = "mec360_analyst_obligation"
PRIORITY = "mec360_analyst_priority"
CASE = "mec360_analyst_case"
ASK = "mec360_analyst_ask"
PARAMS = {
    "business_date": (DATE, "Business date", "date/single", "date"),
    "rca_obligation": (OBLIGATION, "Obligation ID", "string/=", "text"),
    "priority": (PRIORITY, "Priority", "string/=", "text"),
    "case_id": (CASE, "Case ID", "string/=", "text"),
    "ask": (ASK, "Ask a supported question", "string/=", "text"),
}


def tags(query):
    return {
        key: {"id": pid, "name": key, "display-name": label, "type": kind, "required": False}
        for key, (pid, label, _, kind) in PARAMS.items()
        if "{{" + key + "}}" in query
    }


def params(keys):
    return [
        {"id": PARAMS[key][0], "name": PARAMS[key][1], "slug": key, "type": PARAMS[key][2]}
        for key in PARAMS
        if key in keys
    ]


def existing_questions():
    return {q.name: q for q in questions()}


def native(name, sql, db, description, display="table", settings=None, model=False):
    return {
        "name": name,
        "description": description,
        "type": "model" if model else "question",
        "display": display,
        "visualization_settings": settings or {},
        "dataset_query": {
            "database": db,
            "type": "native",
            "native": {"query": sql, "template-tags": tags(sql)},
        },
    }


def catalog(ops):
    old = existing_questions()

    def reuse(name, new_name=None):
        q = old[name]
        return native(
            new_name or q.name,
            q.query,
            DATABASE_ID,
            q.description or "Verified warehouse data.",
            q.display,
            q.settings,
        )

    def local(name, sql, description, model=False):
        return native(name, sql, ops, description, model=model)

    day = (
        "business_date=COALESCE([[CAST({{business_date}} AS date),]] "
        "(SELECT MAX(business_date) FROM analyst.case_worklist))"
    )
    case_filter = "[[AND case_id={{case_id}}]]"
    finding_day = date_filter(FINDINGS)
    detail = native(
        "Obligation evidence",
        f"""SELECT business_date,obligation_id,priority,
        ARRAY_TO_STRING(exception_codes, ', ') exception_codes,
        CAST(expected_paise AS NUMERIC)/100 AS expected_inr,
        CAST(invoiced_paise AS NUMERIC)/100 AS invoiced_inr,
        CAST(posted_paise AS NUMERIC)/100 AS posted_inr,
        CAST(expected_paise-invoiced_paise AS NUMERIC)/100 AS invoice_gap_inr,
        CAST(expected_paise-posted_paise AS NUMERIC)/100 AS posting_gap_inr
        FROM {FINDINGS} WHERE {finding_day}
        [[AND obligation_id={{{{rca_obligation}}}}]] ORDER BY obligation_id LIMIT 500""",
        DATABASE_ID,
        "One verified obligation per row. Blank amount means missing, not zero.",
    )
    daily = native(
        "Daily financial metrics",
        f"""
        SELECT business_date, COUNT(*) AS orders,
        COUNTIF(obligation_count>0) AS active_orders,
        COUNTIF(obligation_count>0 AND exception_count=0) AS matched_active_orders,
        COUNTIF(exception_count>0) AS exception_orders,
        ROUND(100*SAFE_DIVIDE(COUNTIF(obligation_count>0 AND exception_count=0),
        COUNTIF(obligation_count>0)),2) AS match_rate_pct
        FROM {ORDERS} GROUP BY business_date ORDER BY business_date DESC
        """,
        DATABASE_ID,
        "One row per verified business date; rate excludes inactive orders.",
        model=True,
    )
    models = [
        native(
            "Verified orders",
            f"SELECT * FROM {ORDERS}",
            DATABASE_ID,
            "One row per order per latest verified day.",
            model=True,
        ),
        native(
            "Verified financial obligations",
            f"""
            SELECT business_date,obligation_id,priority,exception_codes,
            CAST(expected_paise AS NUMERIC)/100 AS expected_inr,
            CAST(invoiced_paise AS NUMERIC)/100 AS invoiced_inr,
            CAST(posted_paise AS NUMERIC)/100 AS posted_inr
            FROM {FINDINGS}""",
            DATABASE_ID,
            "One obligation per verified business date; amounts in INR; missing stays null.",
            model=True,
        ),
        daily,
        native(
            "Verified publication history",
            f"SELECT * FROM `{PREFIX}.publication_history`",
            DATABASE_ID,
            "Immutable publication markers.",
            model=True,
        ),
        local(
            "Financial case model",
            "SELECT * FROM analyst.case_worklist",
            "Operational mirror, not financial source of truth.",
            model=True,
        ),
        local(
            "Anomaly metrics model",
            "SELECT * FROM analyst.anomaly_metrics",
            "All retained local anomaly reports; insufficient history is not healthy.",
            model=True,
        ),
    ]
    # Fixed-query conversational fallback; not an LLM and never constructs dynamic SQL.
    ask = native(
        "Ask MEC360 (guided)",
        f"""
        WITH stats AS (SELECT COUNT(*) orders, COUNTIF(exception_count>0) exceptions,
        ROUND(100*SAFE_DIVIDE(COUNTIF(obligation_count>0 AND exception_count=0),
        COUNTIF(obligation_count>0)),2) rate FROM {ORDERS} WHERE {date_filter(ORDERS)}),
        prompt AS (SELECT LOWER(COALESCE([[{{{{ask}}}},]] 'help')) AS q)
        SELECT CASE
        WHEN REGEXP_CONTAINS(q,r'match rate|reconciliation rate') THEN 'Match rate (%)'
        WHEN REGEXP_CONTAINS(q,r'exception|mismatch') THEN 'Orders with exceptions'
        WHEN REGEXP_CONTAINS(q,r'orders|order count') THEN 'Total orders'
        ELSE 'Supported questions: total orders, orders with exceptions, match rate' END answer,
        CASE WHEN orders=0 THEN NULL
        WHEN REGEXP_CONTAINS(q,r'match rate|reconciliation rate') THEN CAST(rate AS STRING)
        WHEN REGEXP_CONTAINS(q,r'exception|mismatch') THEN CAST(exceptions AS STRING)
        WHEN REGEXP_CONTAINS(q,r'orders|order count') THEN CAST(orders AS STRING)
        ELSE NULL END value FROM stats CROSS JOIN prompt
        """,
        DATABASE_ID,
        "Scripted read-only data answers; no model or generated SQL.",
    )
    return [
        (
            "01 Financial overview",
            "Read the data readiness card first. Select an explicit business "
            "date; live service status is independent. Posting gaps are not confirmed loss.",
            [
                reuse("Latest pipeline health and financial freshness"),
                *[
                    reuse(n)
                    for n in (
                        "Total orders",
                        "Matched active orders",
                        "Orders with exceptions",
                        "Match rate (%)",
                        "Financial control totals (INR)",
                        "Exception categories",
                        "Priority distribution",
                    )
                ],
                native(
                    "Daily history",
                    daily["dataset_query"]["native"]["query"],
                    DATABASE_ID,
                    daily["description"],
                ),
            ],
        ),
        (
            "02 Exception workbench",
            "Filter by date and priority. Click an obligation for evidence; "
            "a missing amount is blank, not a zero. "
            "Absolute control variance includes missing amounts.",
            [
                reuse("Exception investigation tracker"),
                reuse("Open high-priority obligations"),
                reuse(
                    "Absolute posting variance (INR)", "Absolute control variance (incl. missing)"
                ),
                reuse("Exception resolution across revisions"),
            ],
        ),
        (
            "03 Case management",
            "Select a business date or case ID. Case actions are queued; "
            "only the existing validated worker can change local case state.",
            [
                local(
                    "Case worklist",
                    f"SELECT * FROM analyst.case_worklist WHERE {day} {case_filter} "
                    "ORDER BY CASE priority WHEN 'HIGH' THEN 0 ELSE 1 END, deadline",
                    "One stable case per obligation; deadline is based on case creation.",
                ),
                local(
                    "Case ownership",
                    f"SELECT assigned_team, state, COUNT(*) AS cases "
                    f"FROM analyst.case_worklist WHERE {day} GROUP BY assigned_team,state",
                    "Case counts, not amounts.",
                ),
                local(
                    "Case audit history",
                    "SELECT * FROM analyst.case_history WHERE TRUE "
                    f"{case_filter} ORDER BY occurred_at DESC LIMIT 500",
                    "Synthetic actor labels.",
                ),
                local(
                    "Case action requests",
                    "SELECT * FROM analyst.request_status WHERE TRUE "
                    f"{case_filter} ORDER BY created_at DESC LIMIT 100",
                    "Queued, applied or rejected; refresh after worker sync.",
                ),
            ],
        ),
        (
            "04 Financial investigations",
            "Select an obligation and date. Rule matches are evidence, "
            "not proof of root cause. An incomplete model report does not mean no exception.",
            [
                detail,
                reuse("Financial RCA queue"),
                reuse("Latest completed financial RCA"),
                native(
                    "Rule-based investigation evidence",
                    f"""
                SELECT JSON_VALUE(payload_json,'$.obligation_id') AS obligation_id,
                status, JSON_VALUE(payload_json,'$.routing_decision') AS routing,
                JSON_QUERY(payload_json,'$.deterministic_triage') AS deterministic_triage
                FROM {RCA} WHERE kind='FINANCIAL_EXCEPTION'
                AND {date_filter(FINDINGS, "SAFE_CAST(business_date AS DATE)")}
                [[AND JSON_VALUE(payload_json,'$.obligation_id')={{{{rca_obligation}}}}]]
                ORDER BY created_at DESC LIMIT 100""",
                    DATABASE_ID,
                    "Existing rules-first reports; older reports may not have stored triage.",
                ),
            ],
        ),
        (
            "05 Self-service analytics",
            "Use curated models for visual queries or SQL. "
            "The guided question uses fixed SQL, never an LLM. Native Metabot is optional.",
            [ask, *models],
        ),
        (
            "06 Engineering operations",
            "For engineers: current service status differs from historical "
            "task failures. Local metrics are a periodically refreshed mirror.",
            [
                *[
                    reuse(n)
                    for n in (
                        "Pipeline observation details",
                        "Latest technical RCA",
                        "Recent RCA investigations",
                        "Airflow task states",
                        "Airflow native attempt diagnostics",
                        "Latest technical events",
                    )
                ],
                local(
                    "Operational source freshness",
                    "SELECT * FROM analyst.source_status",
                    "Missing operational store is unavailable, never zero.",
                ),
                local(
                    "Host and pipeline metrics",
                    "SELECT * FROM analyst.monitor_samples ORDER BY observed_at DESC LIMIT 100",
                    "Historical samples, not real-time.",
                ),
                local(
                    "Alert history",
                    "SELECT * FROM analyst.alert_history ORDER BY observed_at DESC",
                    "Opened and resolved alert transitions.",
                ),
                local(
                    "Anomaly signal history",
                    "SELECT * FROM analyst.anomaly_metrics ORDER BY business_date DESC, metric",
                    "Rates in %, gaps in INR.",
                ),
                local(
                    "Recovery plan history",
                    "SELECT * FROM analyst.recovery_status",
                    "Read-only recovery plan states; no execution button.",
                ),
            ],
        ),
        (
            "07 Help and definitions",
            "Daily checklist: 1. Verify freshness. 2. Review high-priority exceptions. "
            "3. Open obligation evidence. 4. Submit a case action. "
            "5. Verify a later revision before closure.\n\n"
            "Orders and obligations have different grains. "
            "An order can contain multiple obligations. "
            "Match rate = matched active orders / active orders. "
            "Blank monetary fields mean missing, not zero. "
            "Missing records contribute to control variance but not comparable-only anomaly gaps. "
            "Pending RCA is not a resolved exception. Insufficient history is not normal. "
            "For details and operator instructions see docs/analyst-workspace.md.",
            [],
        ),
    ]


def scoped(client, path, name, payload, collection_id=None):
    found = [
        x
        for x in request(client, "GET", path)
        if x.get("name") == name
        and not x.get("archived")
        and (collection_id is None or x.get("collection_id") == collection_id)
    ]
    if len(found) > 1:
        raise RuntimeError(f"ambiguous managed object: {name}")
    return found[0] if found else request(client, "POST", path, json=payload)


def operational_database(client):
    matches = [
        d for d in request(client, "GET", "/api/database")["data"] if d["name"] == CONNECTION
    ]
    if matches:
        if len(matches) != 1 or matches[0]["engine"] != "postgres":
            raise RuntimeError("unexpected analyst database")
        return matches[0]["id"]
    result = request(
        client,
        "POST",
        "/api/database",
        json={
            "name": CONNECTION,
            "engine": "postgres",
            "details": {
                "host": "metabase-db",
                "port": 5432,
                "dbname": DATABASE,
                "user": ROLE,
                "password": password(),
                "ssl": False,
            },
        },
    )
    return result["id"]


def drill_settings(settings, target, column, parameter):
    value = copy.deepcopy(settings)
    mapping = {
        parameter: {
            "id": parameter,
            "source": {"type": "column", "id": column, "name": column},
            "target": {"type": "parameter", "id": parameter},
        },
        DATE: {
            "id": DATE,
            "source": {"type": "parameter", "id": DATE, "name": "Business date"},
            "target": {"type": "parameter", "id": DATE},
        },
    }
    key = json.dumps(["name", column], separators=(",", ":"))
    value.setdefault("column_settings", {}).setdefault(key, {})["click_behavior"] = {
        "type": "link",
        "linkType": "dashboard",
        "targetId": target,
        "parameterMapping": mapping,
    }
    return value


def provision(client):
    db = request(client, "GET", f"/api/database/{DATABASE_ID}")
    if db.get("name") != "MEC360 Data Warehouse" or "bigquery" not in db.get("engine", ""):
        raise RuntimeError("unexpected financial data warehouse")
    ops = operational_database(client)
    root = scoped(
        client,
        "/api/collection",
        ROOT,
        {"name": ROOT, "description": "Analyst workspace; original MEC360 dashboard retained."},
    )
    dashboards = {}
    for label, description, cards in catalog(ops):
        name = f"MEC360 · {label}"
        folder = scoped(
            client,
            "/api/collection",
            name,
            {"name": name, "parent_id": root["id"], "description": description},
        )
        dashboard = scoped(
            client,
            "/api/dashboard",
            name,
            {
                "name": name,
                "collection_id": folder["id"],
                "description": description,
            },
            folder["id"],
        )
        dashboards[label] = (folder["id"], dashboard["id"], description, cards)
    for label, (folder, dash, description, cards) in dashboards.items():
        current = request(client, "GET", f"/api/dashboard/{dash}")
        existing = current.get("dashcards", [])
        managed = []
        ids = set()
        keys = set()
        links = " · ".join(f"[{n}](/dashboard/{d[1]})" for n, d in dashboards.items() if n != label)
        text = "**MEC360 workspace guide**\n\n" + description + "\n\n" + links
        guide = next(
            (
                d
                for d in existing
                if d.get("visualization_settings", {})
                .get("text", "")
                .startswith("**MEC360 workspace guide**")
            ),
            {},
        )
        managed.append(
            {
                "id": guide.get("id", -1),
                "card_id": None,
                "row": 0,
                "col": 0,
                "size_x": 24,
                "size_y": 12 if label.startswith("07 ") else 4,
                "parameter_mappings": [],
                "visualization_settings": {
                    "virtual_card": {
                        "display": "text",
                        "dataset_query": {},
                        "visualization_settings": {},
                    },
                    "text": text,
                    "mec360_guide": True,
                },
            }
        )
        row = 4
        col = 0
        for index, spec in enumerate(cards, 2):
            payload = {**spec, "collection_id": folder}
            card = scoped(client, "/api/card", spec["name"], payload, folder)
            request(
                client,
                "PUT",
                f"/api/card/{card['id']}",
                json={k: v for k, v in payload.items() if k not in ("collection_id", "type")},
            )
            ids.add(card["id"])
            if spec["type"] == "model":
                continue  # Model remains independently discoverable in collection.
            query_tags = spec["dataset_query"]["native"]["template-tags"]
            keys.update(query_tags)
            previous = next((d for d in existing if d.get("card_id") == card["id"]), {})
            settings = spec["visualization_settings"]
            if spec["name"] == "Exception investigation tracker":
                settings = drill_settings(
                    settings,
                    dashboards["04 Financial investigations"][1],
                    "obligation_id",
                    OBLIGATION,
                )
            if spec["name"] == "Case worklist":
                settings = drill_settings(settings, dash, "case_id", CASE)
            scalar = spec["display"] == "scalar"
            height = 4 if scalar else 8
            width = 6 if scalar else 24
            if not scalar and col:
                row += 4
                col = 0
            managed.append(
                {
                    "id": previous.get("id", -index),
                    "card_id": card["id"],
                    "row": row,
                    "col": col,
                    "size_x": width,
                    "size_y": height,
                    "parameter_mappings": [
                        {
                            "parameter_id": tag["id"],
                            "card_id": card["id"],
                            "target": ["variable", ["template-tag", key]],
                        }
                        for key, tag in query_tags.items()
                    ],
                    "visualization_settings": settings,
                }
            )
            col += width
            if col == 24:
                row += height
                col = 0
        if col:
            row += 4
        # Preserve any manually added cards. No deletion of original or user-added content.
        for item in existing:
            if item.get("card_id") in ids or item.get("id") == guide.get("id"):
                continue
            item = {**item, "row": max(row, item["row"])}
            row = item["row"] + item["size_y"]
            managed.append(item)
        managed_params = params(keys)
        known = {p["id"] for p in managed_params}
        managed_params.extend(p for p in current.get("parameters", []) if p["id"] not in known)
        request(
            client,
            "PUT",
            f"/api/dashboard/{dash}",
            json={
                "description": description,
                "dashcards": managed,
                "parameters": managed_params,
                "tabs": current.get("tabs", []),
            },
        )
        print(f"Ready: {label} — {BASE_URL}/dashboard/{dash}")
    return dashboards


def provision_action(client):
    """Create a queue-only native model action; never execute it during provisioning."""
    ops = operational_database(client)
    models = [
        c
        for c in request(client, "GET", "/api/card")
        if c.get("name") == "Financial case model"
        and not c.get("archived")
        and c.get("database_id", ops) == ops
    ]
    if len(models) != 1:
        raise RuntimeError("expected one financial case model; run analyst-setup first")
    model = models[0]
    sql = (Path(__file__).resolve().parents[1] / "sql" / "analyst_case_action.sql").read_text()
    fields = {
        "business_date": "date",
        "case_id": "text",
        "version": "number",
        "action": "text",
        "actor": "text",
        "note": "text",
        "team": "text",
    }
    template = {
        name: {
            "id": f"mec360_request_{name}",
            "name": name,
            "display-name": name.replace("_", " ").title(),
            "type": kind,
            "required": name != "team",
        }
        for name, kind in fields.items()
    }
    action_name = "MEC360 · Submit case request"
    payload = {
        "name": action_name,
        "type": "query",
        "model_id": model["id"],
        "database_id": ops,
        "description": "Queue only; the MEC360 worker validates the case version and transition.",
        "dataset_query": {
            "database": ops,
            "type": "native",
            "native": {"query": sql, "template-tags": template},
        },
        "parameters": [
            {
                "id": tag["id"],
                "type": {"date": "date/single", "number": "number/="}.get(tag["type"], "string/="),
                "name": tag["display-name"],
                "slug": name,
            }
            for name, tag in template.items()
        ],
    }
    matches = [
        a
        for a in request(client, "GET", "/api/action")
        if a.get("name") == action_name and a.get("model_id") == model["id"]
    ]
    if len(matches) > 1:
        raise RuntimeError("ambiguous case request action")
    action = (
        request(client, "PUT", f"/api/action/{matches[0]['id']}", json=payload)
        if matches
        else request(client, "POST", "/api/action", json=payload)
    )
    action_id = action["id"] if action and action.get("id") else matches[0]["id"]
    target = [
        d
        for d in request(client, "GET", "/api/dashboard")
        if d.get("name") == "MEC360 · 03 Case management" and not d.get("archived")
    ]
    if len(target) != 1:
        raise RuntimeError("expected one managed case dashboard")
    dash_id = target[0]["id"]
    dashboard = request(client, "GET", f"/api/dashboard/{dash_id}")
    cards = dashboard.get("dashcards", [])
    if not any(c.get("action_id") == action_id for c in cards):
        cards.append(
            {
                "id": -1,
                "card_id": None,
                "action_id": action_id,
                "row": max((c["row"] + c["size_y"] for c in cards), default=0),
                "col": 0,
                "size_x": 8,
                "size_y": 3,
                "parameter_mappings": [],
                "visualization_settings": {
                    "virtual_card": {
                        "display": "action",
                        "dataset_query": {},
                        "visualization_settings": {},
                    },
                    "button.label": "Submit case request",
                },
            }
        )
        request(
            client,
            "PUT",
            f"/api/dashboard/{dash_id}",
            json={
                "dashcards": cards,
                "parameters": dashboard.get("parameters", []),
                "tabs": dashboard.get("tabs", []),
            },
        )
    print(f"Queue-only action ready: {action_id}; never share a public link.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--actions", action="store_true")
    args = parser.parse_args()
    if args.plan:
        for label, _, cards in catalog(999):
            print(label, len(cards), "questions/models")
        return
    ensure_billing_disabled()
    with httpx.Client(base_url=BASE_URL, timeout=60) as client:
        email = input("Metabase login email: ").strip()
        secret = getpass("Metabase password (hidden): ")
        session = request(
            client, "POST", "/api/session", json={"username": email, "password": secret}
        )
        del secret
        client.headers["X-Metabase-Session"] = session["id"]
        if args.actions:
            provision_action(client)
        else:
            provision(client)


if __name__ == "__main__":
    main()
