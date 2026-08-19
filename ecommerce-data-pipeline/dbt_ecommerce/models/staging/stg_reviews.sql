{{ config(materialized='view') }}

with source as (
    select * from {{ source('ecom_raw', 'reviews') }}
),

renamed as (
    select
        review_id,
        order_id,
        rating,
        nullif(trim(comment), '') as comment,
        review_date,
        _loaded_at
    from source
)

select * from renamed
