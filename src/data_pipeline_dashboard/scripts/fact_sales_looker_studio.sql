select
	tim.year as `year`,
	tim.quarter as `quarter`,
	tim.month as `month`,
	tim.week as `week`,
	tim.day as `day`,
	orders.order_status as `order_status`,
    orders.order_id as `order_id`,
	customers.customer_unique_id as `customer_unique_id`,
	customers.customer_id as `customer_id`,
	products.product_name as `product_name`,
	products.product_name_english as `product_name_english`,
	payments.payment_type as `payment_type`,
    payments.payment_id as `payment_id`,
	sales.seller_id as `seller_id`,
	sales.freight_value as `freight_value`,
	sales.price as `price`,
	sales.total as `total`
    sales.allocation_ratio as `allocation_ratio`
from
	`olist.fact_Sales` as `sales`
left join
	`olist.dim_Time` as `tim`
on
	tim.time_id = sales.time_id
left join
	`olist.dim_Orders` as `orders`
on
	orders.order_id = sales.order_id
left join
	`olist.dim_Customers` as `customers`
on
	customers.customer_unique_id = sales.customer_unique_id
left join
	`olist.dim_Products` as `products`
on
	products.product_id = sales.product_id
left join
	`olist.dim_Payments` as `payments`
on
	payments.payment_id = sales.payment_id;