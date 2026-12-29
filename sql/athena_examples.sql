-- Queries for Amazon Athena. Choose the database and workgroup from the stack outputs.

-- Which suppliers are getting worse at delivering on time?
select supplier_id, order_month, on_time_pct, on_time_change, fill_rate_pct
from supplier_scorecard
where on_time_change < 0
order by on_time_change;

-- Which open orders are already late, and what are they worth?
select supplier_id, po_number, sku, promised_date,
       date_diff('day', promised_date, current_date) as days_late,
       quantity_ordered * unit_price as open_value
from order_lines
where shipped_date is null and promised_date < current_date
order by open_value desc
limit 20;

-- What did the table look like before today's load? (Iceberg time travel)
select count(*) as order_lines
from order_lines for timestamp as of (current_timestamp - interval '1' day);
