{% test not_null_proportion_multiple_columns(model, ignore_values="", at_least=0.05) %}

    {#- `columns` is a list of column-name strings.
        When the test carries a `where` config (e.g. __most_recent_year__), dbt hands
        us the filtered subquery as a plain string instead of a Relation, and
        adapter.get_columns_in_relation() only accepts a Relation ('str' object has no
        attribute 'database'). Probe the subquery in that case so the test supports
        partition-scoped runs on large tables. The Relation path is unchanged. -#}
    {%- if model is string -%}
        {%- set columns = [] -%}
        {%- if execute -%}
            {%- set probe = run_query("select * from " ~ model ~ " limit 0") -%}
            {%- set columns = probe.column_names | list -%}
        {%- endif -%}
    {%- else -%}
        {%- set columns = (
            adapter.get_columns_in_relation(model)
            | map(attribute="name")
            | list
        ) -%}
    {%- endif -%}
    {% set suffix = "_nulls" %}
    {% set pivot_columns_query %}

        with null_counts as(

            select
                {% for column in columns -%}
                SUM(CASE WHEN {{ adapter.quote(column) }} IS NULL THEN 1 ELSE 0 END) AS {{ column }}{{ suffix }},
                {%- endfor %}
                count(*) as total_records
                from {{ model }}
        ),

        -- unnest an array literal rather than UNION ALL-ing one select per column:
        -- a union arm per column overruns BigQuery's query planner on wide tables
        -- (it fails at ~480 columns with "query is too complex")
        pivot_columns as (

            select p.column_name, p.quantity, total_records
            from null_counts, unnest([
                {% for column in columns -%}
                struct('{{ column }}' as column_name, {{ column }}{{ suffix }} as quantity){% if not loop.last %},{% endif %}
                {%- endfor %}
            ]) as p
        ),

        faulty_columns as (
            select
                *
            from pivot_columns
            where
                quantity / total_records > (1 - {{ at_least }}) and column_name not in ('{{ ignore_values | join("', '") }}')

        )
        select * from faulty_columns
    {% endset %}
    with
        validation_errors as (
            {%- set errors = dbt_utils.get_query_results_as_dict(
                pivot_columns_query
            ) -%}
    {% if errors["column_name"] != () %}
                {% for e in errors["column_name"] | unique %}

                    {%- set colors = {
                        "vermelho": "\033[31m",
                        "amarelo": "\033[33m",
                        "reset": "\033[0m",
                    } %}

                    {% set proc_err = (
                        errors["quantity"][loop.index0]
                        / errors["total_records"][loop.index0]
                    ) * 100 %}

                    {#- O teste só procura coluna inteira vazia (manual da equipe,
                        ADR-0004; reformulação na #2412). Uma coluna com algum valor
                        passa com qualquer `at_least` maior que 0 e até a proporção
                        preenchida. A comparação no SQL usa o valor exato; aqui só a
                        exibição é arredondada, para baixo e com 2 algarismos
                        significativos, para nunca sugerir 0 (que desliga o teste)
                        nem um valor acima do preenchido (que ainda falharia). -#}
                    {% set filled = 1 - (errors["quantity"][loop.index0] | float) / (
                        errors["total_records"][loop.index0] | float
                    ) %}

                    {#- `round(15)` tira o ruído de ponto flutuante (0.0999…98 → 0.1)
                        antes de arredondar para baixo. -#}
                    {% set filled_clean = filled | round(15) %}
                    {% set ns = namespace(scale=1) %}
                    {% for _ in range(30) %}
                        {% if filled_clean > 0 and filled_clean * ns.scale < 10 %}
                            {% set ns.scale = ns.scale * 10 %}
                        {% endif %}
                    {% endfor %}
                    {% set digits = (filled_clean * ns.scale) | round(0, "floor") %}
                    {% set shown = digits / ns.scale %}
                    {#- Confere com a mesma conta do SQL; se o valor exibido ainda
                        falharia, desce um passo. -#}
                    {% if (errors["quantity"][loop.index0] | float) / (
                        errors["total_records"][loop.index0] | float
                    ) > (1 - shown) %}
                        {% set shown = (digits - 1) / ns.scale %}
                    {% endif %}

                    {%- set recommended_message = (
                        " - "
                        ~ colors.amarelo
                        ~ "Coluna não está vazia: para ela passar, use 'at_least' de no máximo "
                        ~ shown
                        ~ colors.reset
                    ) %}

                    {% if filled <= 0.0 %}
                        {%- set recommended_message = (
                            " - "
                            ~ colors.vermelho
                            ~ "Coluna totalmente vazia!"
                            ~ colors.reset
                        ) %}
                    {% endif %}

                    {{
                        log(
                            "Coluna: "
                            ~ e
                            ~ " - Resultado: "
                            ~ colors.vermelho
                            ~ "FAIL"
                            ~ colors.reset
                            ~ recommended_message
                            ~ " - Quantidade Null: "
                            ~ errors["quantity"][loop.index0]
                            ~ " - Total: "
                            ~ errors["total_records"][loop.index0]
                            ~ " - Proporção Null: "
                            ~ "%0.2f"
                            | format(proc_err | float),
                            info=True,
                        )
                    }}

                    select '{{e}}' as column
                    {% if not loop.last %}
                        union all
                    {% endif %}
                {% endfor %}
            )
        select *
        from validation_errors
    {% else %}select 1 as column) select * from validation_errors where column != 1
    {% endif %}

{% endtest %}
