{% test no_future_dates(model, column_name) %}
-- Generic custom test: fails if any row has a date/timestamp in the future.
-- Guards against clock-skew / bad test data leaking into prod (this exact
-- issue was found in the raw orders feed - see docs/data_quality_report.md).

select *
from {{ model }}
where {{ column_name }} > current_timestamp()

{% endtest %}
