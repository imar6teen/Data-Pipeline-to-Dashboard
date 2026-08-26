select
	DATE(tim1.year, tim1.month, tim1.day) as `date`,
	loc.state as `state`,
	loc.city as `city`,
	fr.review_score as `review_score`
from
	`olist.fact_Reviews` as fr
left join
	`olist.dim_Time` as tim1
on
	tim1.time_id = fr.time_id
left join
	`olist.dim_Location` as loc
on
	loc.location_id = fr.location_id