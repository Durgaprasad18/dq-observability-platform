# Project Roadmap

1. **Extract check logic into a tested Python package (`dq_core`) with pytest on local Spark**
   - *Rationale*: Enables unit testing of data quality validation rules locally without requiring an active Databricks cluster.

2. **GitHub Actions CI (ruff + pytest)**
   - *Rationale*: Automates code linting and test execution on every pull request to maintain code quality.

3. **Move `TABLE_CONFIG` to validated YAML**
   - *Rationale*: Decouples pipeline configuration from execution code, allowing easier management and validation of table rules.

4. **Schema-drift detection (snapshot + diff per run)**
   - *Rationale*: Proactively alerts engineering teams when upstream source schemas change unexpectedly before data quality gates trigger.

5. **Harden LLM diagnosis (pydantic validation of JSON output, golden-set evaluation, caching by failure signature)**
   - *Rationale*: Prevents parsing errors from LLM malformed responses and reduces API costs by caching diagnosis results for recurring failure signatures.

6. **Unify the two `write_to_quarantine` helpers**
   - *Rationale*: Silver and gold layer versions currently have differing function signatures; unifying them simplifies quarantine logging across layers.

7. **Fix false-positive completeness mismatches in `log_completeness`**
   - *Rationale*: The current comparison of `order_items.count()` (Silver) vs `fact_orders` (Gold) counts can report mismatches because `oi_valid` drops rows failing the (commented-out) referential check, and `fact_orders` uses an inner join to `orders`. This logic requires redesign or documentation of the known discrepancy.
