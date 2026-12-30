# MEC360 engineering standards

- Treat amounts as integer INR minor units (paise); never float. Require explicit currency and sign conventions. Never silently repair invalid financial data.
- Reconcile by stable financial obligation ID, not order ID alone. Preserve all exception codes; don't multiply amounts through many-to-many joins. A legitimate split shipment or refund is its own obligation.
- Keep business policy separate from API, storage and orchestration. Version rules and snapshot inputs. Document assumptions; do not claim simulated rules are Flipkart or regulatory policy.
- Validate source contracts, pagination completeness, identity uniqueness and reconciliation cardinality before publication. Do not confuse a valid business exception with a technical failure.
- Publish atomically, retain historical results, make replay idempotent, and require an explicit logical business date. Never use wall-clock time to select financial records.
- Use parameterized SQL, local-only service binding, least privilege, no credentials in source or logs. Use synthetic data only.
- Use small typed functions, clear names, dependency injection at I/O boundaries, explicit exceptions, no broad silent exception handlers. Add comments for business rationale, not obvious syntax.
- Keep tests deterministic; cover nominal, boundary, failure and replay scenarios. Run `ruff check .`, `ruff format --check .`, `pytest` before handoff. Pin direct dependencies; resolve a lock before deployment.
- Prefer native Python locally. Add Docker services one at a time; avoid concurrent Spark, Airflow and Metabase until memory has been measured. Keep cloud adapters separate.
