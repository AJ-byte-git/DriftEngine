"""
app/agent/prompts.py
─────────────────────
All LLM prompt templates — single source of truth.

Rules (docs/architecture/guide.md § Prompt Engineering Guidelines):
- Named constants only — never inline strings in other modules.
- Never remove "No explanation. No markdown." instruction.
- Always include {schema_snapshot} — LLM must know current schema.
- Always include {rag_examples} — pass empty string if no examples retrieved.
- Truncate {value_sample} to 200 characters maximum (enforced by caller).
- Truncate {rag_examples} to top-3 if token budget is tight (enforced by llm_agent.py).
- Output format contract must be preserved when updating wording.
- What a prompt asks for must pass app/validation/allowlist.py: one statement, one
  ALTER TABLE subcommand, for the given table and column.
"""

# ── PROMPT_NESTED_DDL ─────────────────────────────────────────────────────────
# Invoked for NEW_NESTED drift items.
# RAG few-shot examples injected as {rag_examples}.

PROMPT_NESTED_DDL = """\
You are a PostgreSQL DDL expert. A JSON payload contains a new key with a nested structure.

Table: {table_name}
Column: {column_name}
Value sample: {value_sample}
Current table columns: {schema_snapshot}

Similar past resolutions:
{rag_examples}

Propose a single JSONB column named exactly {column_name}.
Use exactly one ADD COLUMN. Do NOT add other columns, constraints or defaults.

Return ONLY a valid PostgreSQL ALTER TABLE statement.
No explanation. No markdown. No semicolon at the end.\
"""

# ── PROMPT_TYPE_CONFLICT ──────────────────────────────────────────────────────
# Invoked for TYPE_CONFLICT drift items.
# RAG examples of past conflict resolutions injected as {rag_examples}.

PROMPT_TYPE_CONFLICT = """\
You are a PostgreSQL DDL expert. A type conflict has been detected.

Table: {table_name}
Column: {column_name}
Existing PostgreSQL type: {existing_type}
Incoming value type: {incoming_type}
Value sample: {value_sample}
Current table columns: {schema_snapshot}

Similar past conflict resolutions:
{rag_examples}

Propose a lossless type change of {column_name}: the new type must keep every value the column already holds, exactly, and accept the incoming value. If no other type does both, use TEXT.
Use exactly one ALTER COLUMN {column_name} TYPE. Do NOT add, drop or rename a column. Do NOT propose DROP, DELETE, TRUNCATE, or type narrowing.

Return ONLY a valid PostgreSQL ALTER TABLE statement.
No explanation. No markdown. No semicolon at the end.\
"""

# ── PROMPT_SELF_HEAL ──────────────────────────────────────────────────────────
# Invoked by HealingAgent when an INSERT execution fails.
# RAG examples of similar past DLQ failures injected as {rag_examples}.

PROMPT_SELF_HEAL = """\
You are a PostgreSQL expert. An INSERT statement failed.

Table: {table_name}
Current table schema: {schema_snapshot}
Failed SQL: {failed_sql}
PostgreSQL error: {pg_error_message}
Traceback: {pg_traceback}

Similar past failures and their resolutions:
{rag_examples}

Rewrite the INSERT to resolve the error.
Use explicit column names and %s positional parameters.
Use one row of VALUES: no subqueries, no WITH, no ON CONFLICT.
Keep every column, under the same name, with its own %s: the stored row must hold each
value as it was sent. A cast is allowed. Do not rename, omit or replace a column.
End with RETURNING id.
Do NOT use json_populate_record. Do NOT use SELECT *. Do NOT modify the schema.

Return ONLY a valid PostgreSQL INSERT statement.
No explanation. No markdown. No semicolon at the end.\
"""
