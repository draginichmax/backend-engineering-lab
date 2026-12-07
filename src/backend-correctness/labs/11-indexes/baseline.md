`SELECT * FROM lab_index_orders WHERE customer_id = 42;`

before index

Gather (cost=1000.00..8020.50 rows=30 width=113) (actual time=0.514..21.964 rows=30 loops=1)
Workers Planned: 2
Workers Launched: 2
Buffers: shared hit=5455
-> Parallel Seq Scan on lab_index_orders (cost=0.00..7017.50 rows=12 width=113) (actual time=0.414..14.531 rows=10 loops=3)
Filter: (customer_id = 42)
Rows Removed by Filter: 99990
Buffers: shared hit=5455
Planning Time: 0.139 ms
Execution Time: 22.007 ms

`CREATE INDEX lab_index_orders_customer_id
ON lab_index_orders (customer_id);`

after index

Bitmap Heap Scan on lab_index_orders (cost=4.53..118.23 rows=30 width=113) (actual time=0.092..0.367 rows=30 loops=1)
Recheck Cond: (customer_id = 42)
Heap Blocks: exact=30
Buffers: shared hit=30 read=2
-> Bitmap Index Scan on lab_index_orders_customer_id (cost=0.00..4.52 rows=30 width=0) (actual time=0.069..0.069 rows=30 loops=1)
Index Cond: (customer_id = 42)
Buffers: shared read=2
Planning:
Buffers: shared hit=27 read=1 dirtied=1
Planning Time: 0.777 ms
Execution Time: 0.430 ms

30 рядків в обох планах; Parallel Seq Scan змінився на bitmap index/heap scan; буфери виконання зменшилися з 5455 hit до 30 hit + 2 read у цих запусках
