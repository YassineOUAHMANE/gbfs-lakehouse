select
    system_id,
    system_name,
    timezone,
    operator
from {{ ref('stg_gbfs__system_information') }}
