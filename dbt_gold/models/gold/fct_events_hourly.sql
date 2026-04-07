-- fct_events_hourly.sql
-- Gold layer: hourly event aggregation fact table
-- Source: Silver Delta table (cleaned, typed, deduplicated events)
-- Materialization: incremental (merge on surrogate_key)

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='surrogate_key',
        file_format='delta',
        partition_by={
            'field': 'event_hour',
            'data_type': 'timestamp',
            'granularity': 'hour'
        },
        post_hook=[
            "OPTIMIZE {{ this }} ZORDER BY (event_hour, event_type, region)"
        ]
    )
}}

with silver_events as (
    select
        event_id,
        event_type,
        event_timestamp,
        date_trunc('hour', event_timestamp)   as event_hour,
        source_system,
        user_id,
        region,
        is_valid,
        _silver_processed_at
    from delta.`/delta/silver/events`
    where is_valid = true

    {% if is_incremental() %}
        -- Incremental: only process events newer than the latest event_hour in Gold
        and event_timestamp > (
            select coalesce(max(event_hour), '1970-01-01')
            from {{ this }}
        )
    {% endif %}
),

hourly_aggregates as (
    select
        {{ dbt_utils.generate_surrogate_key(['event_hour', 'event_type', 'region', 'source_system']) }}
                                                    as surrogate_key,
        event_hour,
        event_type,
        region,
        source_system,
        count(distinct event_id)                    as event_count,
        count(distinct user_id)                     as unique_users,
        count(distinct session_id)                  as unique_sessions,

        -- Window function: cumulative event count per event_type per day
        sum(count(distinct event_id)) over (
            partition by event_type, date_trunc('day', event_hour)
            order by event_hour
            rows between unbounded preceding and current row
        )                                           as cumulative_daily_event_count,

        -- Window function: 7-day rolling average events per hour
        avg(count(distinct event_id)) over (
            partition by event_type, region
            order by event_hour
            rows between 167 preceding and current row
        )                                           as rolling_7d_avg_hourly_events,

        max(_silver_processed_at)                   as _last_silver_processed_at,
        current_timestamp()                         as _gold_updated_at

    from silver_events
    group by
        event_hour,
        event_type,
        region,
        source_system
)

select * from hourly_aggregates
