select
	tim1.year as `order_delivered_customer_year`,
	tim1.month as `order_delivered_customer_month`,
	tim1.day as `order_delivered_customer_day`,
	tim2.year as `order_estimated_delivery_year`,
	tim2.month as `order_estimated_delivery_year`,
	tim2.day as `order_estimated_delivery_year`,
	fd.order_id as `order_id`
from
	`olist.fact_Delivery` as fd
left join
	`olist.dim_Time` as tim1
on
	tim1.time_id = fd.order_delivered_customer_time_id
left join
	`olist.dim_Time` as tim2
on
	tim2.time_id = fd.order_estimated_delivery_time_id
where
	tim1.year is not null
	and tim2.year is not null
	and fd.order_id is not null