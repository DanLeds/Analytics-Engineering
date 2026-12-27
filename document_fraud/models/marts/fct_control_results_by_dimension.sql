{{ config(
    indexes=[
        {'columns': ['dimension_name', 'dimension_value'], 'unique': True}
    ]
) }}

{% set dimensions = {
    'control_name': "coalesce(controls.control_name, 'unknown')",
    'channel_acquisition_id': "coalesce(controls.control_channel_acquisition_id, 'client na')",
    'document_category': "coalesce(controls.document_category, 'unknown')",
    'document_issuing_country': "coalesce(controls.document_issuing_country, 'unknown')",
    'document_issue_year': "coalesce(controls.document_issue_year, 'unknown')",
} %}

with dimensions as (
    {% for name in dimensions %}
        {% if not loop.first %}
            union all
        {% endif %}
        select '{{ name }}' as dimension_name
    {% endfor %}
),

-- One row per control and dimension
unpivoted as (
    select
        controls.event_control_id,
        controls.control_position,
        controls.document_id,
        controls.control_status,
        controls.control_issue_at,
        dimensions.dimension_name,
        case dimensions.dimension_name
            {% for name, value in dimensions.items() %}
                when '{{ name }}' then {{ value }}
            {% endfor %}
        end as dimension_value
    from {{ ref('int_document_controls_enriched') }} as controls
    cross join dimensions
    where {{ lookback_filter('controls.control_issue_at') }}
),

with_status as (
    select
        document_id,
        dimension_name,
        dimension_value,
        {{ document_status('document_id, dimension_name, dimension_value') }} as document_status
    from unpivoted
),

aggregated as (
    select
        dimension_name,
        dimension_value,
        {{ status_counts() }}
    from with_status
    group by dimension_name, dimension_value
)

select
    dimension_name,
    dimension_value,
    count_document,
    count_ok,
    {{ calculate_percentage('count_ok', 'count_document') }} as perc_ok,
    count_ko,
    {{ calculate_percentage('count_ko', 'count_document') }} as perc_ko,
    count_na,
    {{ calculate_percentage('count_na', 'count_document') }} as perc_na,
    count_null,
    {{ calculate_percentage('count_null', 'count_document') }} as perc_null,
    {{ dbt.hash("dimension_name || '|' || dimension_value") }} as unique_key
from aggregated
