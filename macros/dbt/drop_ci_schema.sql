-- macros/drop_ci_schema.sql
{% macro drop_ci_schema(schema, database=None, dry_run=False) %}

  {{ log("=== drop_ci_schema: start ===", info=true) }}
  {{ log("Input schema   : " ~ schema, info=true) }}
  {{ log("Input database : " ~ (database if database else "(none, using target.database)"), info=true) }}
  {{ log("Dry run        : " ~ dry_run, info=true) }}

  {# require a schema #}
  {% if not schema %}
    {{ log("ERROR: schema argument is empty", info=true) }}
    {{ exceptions.raise_compiler_error("schema is required") }}
  {% endif %}

  {# pick database: explicit arg or default to target.database #}
  {% set db = (database if database else target.database) %}
  {{ log("Resolved database: " ~ db, info=true) }}

  {# enforce CI naming rules #}
  {% if not schema.startswith('DBT_CI_PR_') %}
    {{ log("ERROR: guard failed, schema '" ~ schema ~ "' does not start with DBT_CI_PR_", info=true) }}
    {{ exceptions.raise_compiler_error("schema must start with DBT_CI_PR_") }}
  {% endif %}
  {% if not db.endswith('_TEST_DB') %}
    {{ log("ERROR: guard failed, database '" ~ db ~ "' does not end with _TEST_DB", info=true) }}
    {{ exceptions.raise_compiler_error("database must end with _TEST_DB") }}
  {% endif %}
  {{ log("Guards passed", info=true) }}

  {# find all schemas in db that start with the schema name #}
  {% set find_sql -%}
    select schema_name
    from {{ adapter.quote(db) }}.information_schema.schemata
    where schema_name ilike '{{ schema }}%'
  {%- endset %}

  {{ log("Lookup query:" ~ find_sql, info=true) }}
  {% set res = run_query(find_sql) %}
  {% set total = res.rows | length %}
  {{ log("Schemas matched: " ~ total, info=true) }}

  {% if total == 0 %}
    {{ log("Nothing to drop for pattern '" ~ schema ~ "%' in " ~ db, info=true) }}
  {% else %}
    {% for row in res.rows %}
      {{ log("  matched [" ~ loop.index ~ "/" ~ total ~ "]: " ~ row[0], info=true) }}
    {% endfor %}
  {% endif %}

  {# loop and drop each matched schema #}
  {% for row in res.rows %}
    {% set sname = row[0] %}
    {% set drop_sql -%}
      drop schema if exists {{ adapter.quote(db) }}.{{ adapter.quote(sname) }} cascade
    {%- endset %}
    {{ log("Dropping [" ~ loop.index ~ "/" ~ total ~ "]: " ~ sname, info=true) }}
    {{ log("  SQL: " ~ drop_sql, info=true) }}
    {% if dry_run %}
      {{ log("  [DRY RUN] not executed: " ~ sname, info=true) }}
    {% else %}
      {% do run_query(drop_sql) %}
      {{ log("  Dropped: " ~ sname, info=true) }}
    {% endif %}
  {% endfor %}

  {% if dry_run %}
    {{ log("=== drop_ci_schema: dry run, would drop " ~ total ~ " schema(s) ===", info=true) }}
  {% else %}
    {{ log("=== drop_ci_schema: done, dropped " ~ total ~ " schema(s) ===", info=true) }}
  {% endif %}

{% endmacro %}