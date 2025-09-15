create materialized view accrecpay_view as (
WITH date_series AS (
  SELECT 
    generate_series(
    '2024-07-01'::DATE, -- Start date
    now()::DATE, -- End date
    INTERVAL '1 day' -- Step interval
    )::date AS date_dt
),
accrecpay_lag as (
	select *, 
	coalesce(lead(a.date_dt, 1) over w, now()::date + interval '1' day) as lead_date,
	sum(a.acc_rec) over w as sum_rec,
	sum(a.acc_pay) over w as sum_pay
	from accrecpay a
	window w as (partition by a."C_agent", a."frc-base", a.frc, a.contract, a.doc, a.buy_supply 
		order by a.date_dt rows between unbounded preceding and current row)
	order by a.date_dt
),
sum_accrecpay as (
select *, 
	case when sum_rec > sum_pay then sum_rec - sum_pay
		when sum_rec <= sum_pay then null end as rem_rec,
	case when sum_rec > sum_pay then null 
		when sum_rec < sum_pay then sum_pay - sum_rec end as rem_pay
from accrecpay_lag ac
), 
res_table as (
SELECT 
  row_number() over(order by ds.date_dt, arp.frc) as id,
  ds.date_dt,
  arp."date_create",
  arp."acc",
  arp."C_agent",
  arp."frc-base",
  arp.frc,
  arp.contract,
  arp.buy_supply,
  arp.doc,
  case when arp.rem_rec < 0.01 then null else arp.rem_rec end as rem_rec,
  case when arp.rem_pay < 0.01 then null else arp.rem_pay end as rem_pay         
FROM date_series ds
left JOIN sum_accrecpay arp 
ON ds.date_dt BETWEEN coalesce(arp.date_dt - interval '1' day, '2024-01-01') AND arp.lead_date - interval '1' day
where arp.rem_rec > 0 or arp.rem_pay > 0
)
select * 
from res_table re
where re.date_dt >= '2025-01-01'::date
)

CREATE SEQUENCE accrecpay_id_seq START 1 INCREMENT BY 1;  
--ALTER materialized view ALTER COLUMN id SET DEFAULT nextval('user_id_seq'); 

CREATE UNIQUE INDEX ON accrecpay_view (id);

-- Refresh materialized view
create or replace function refresh_accrecpay_view()
returns trigger language plpgsql
as $$
begin
    REFRESH MATERIALIZED VIEW CONCURRENTLY accrecpay_view;
    return null;
end $$;

create trigger refresh_accrecpay_view
after insert or update or delete or truncate
on accrecpay for each statement
execute procedure refresh_accrecpay_view();
