CREATE DATABASE test
USE test
create table demo (device string tag, value double field)
insert into demo values (2021-01-01T09:05:00, 'd1', 3)
insert into demo values (2021-01-01T09:07:00, 'd1', 5)
insert into demo values (2021-01-01T09:09:00, 'd1', 3)
insert into demo values (2021-01-01T09:10:00, 'd1', 1)
insert into demo values (2021-01-01T09:08:00, 'd2', 2)
insert into demo values (2021-01-01T09:15:00, 'd2', 4)
FLUSH
CLEAR ATTRIBUTE CACHE
create table demo2 (device string tag, value double field)
insert into demo2 values (2021-01-01T09:04:00, 'd1', null)
insert into demo2 values (2021-01-01T09:05:00, 'd1', 3)
insert into demo2 values (2021-01-01T09:07:00, 'd1', 5)
insert into demo2 values (2021-01-01T09:09:00, 'd1', 3)
insert into demo2 values (2021-01-01T09:10:00, 'd1', 1)
insert into demo2 values (2021-01-01T09:06:00, 'd2', null)
insert into demo2 values (2021-01-01T09:08:00, 'd2', 2)
insert into demo2 values (2021-01-01T09:15:00, 'd2', 4)
insert into demo2 values (2021-01-01T09:20:00, null, null)
insert into demo2 values (2021-01-01T09:21:00, null, 1)
insert into demo2 values (2021-01-01T09:22:00, null, 2)
FLUSH
CLEAR ATTRIBUTE CACHE
create table demo3 (Device string tag, t2 string tag, t3 string tag, a1 string attribute, Flow int64 field, f2 int32 field, f3 double field,f4 float field, date date field, timestamp timestamp field, string string field)
insert into demo3 values (1970-01-01T08:00:00.000+08:00, 'd0', 'd0', 'd0', 'd0', 3, 3, 3.0, 3.0, '1970-01-01', 3, '3')
insert into demo3 values (1970-01-01T08:00:00.001+08:00, 'd0', 'd0', 'd0', 'd0', 5, 5, 5.0, 5.0, '1970-01-01', 5, '5')
insert into demo3 values (1970-01-01T08:00:00.002+08:00, 'd0', 'd0', 'd0', 'd0', 3, 3, 3.0, 3.0, '1970-01-01', 3, '3')
insert into demo3 values (1970-01-01T08:00:00.003+08:00, 'd0', 'd0', 'd0', 'd0', 1, 1, 1.0, 1.0, '1970-01-01', 1, '1')
insert into demo3 values (1970-01-01T08:00:00.004+08:00, 'd0', 'd0', 'd0', 'd0', null, null, null, null, null, null, null)
FLUSH
insert into demo3 values (1970-01-01T08:00:00.005+08:00, 'd1', 'd1', 'd1', 'd1', 2, 2, 2.0, 2.0, '1970-01-01', 2, '2')
insert into demo3 values (1970-01-01T08:00:00.006+08:00, 'd1', 'd1', 'd1', 'd1', null, null, null, null, null, null, null)
insert into demo3 values (1970-01-01T08:00:00.007+08:00, 'd1', 'd1', 'd1', 'd1', 4, 4, 4.0, 4.0, '1970-01-01', 4, '4')
insert into demo3 values (1970-01-01T08:00:00.008+08:00, null, null, null, null, null, null, null, null, null, null, null)
CLEAR ATTRIBUTE CACHE
SELECT *, count(value) OVER () AS cnt FROM demo ORDER BY device,time
SELECT *, count(value) OVER (PARTITION BY device) AS cnt FROM demo ORDER BY device, time
SELECT *, count(value) OVER (PARTITION BY device) AS cnt FROM demo2 ORDER BY device,time
SELECT *, count(value) OVER (ORDER BY value) AS cnt FROM demo ORDER BY value, device, time
SELECT *, count(value) OVER (ORDER BY value) AS cnt FROM demo2 ORDER BY value, device, time
SELECT *, rank() OVER (PARTITION BY device ORDER BY value) AS rnk FROM demo ORDER BY device, value, time
SELECT *, count(value) OVER (PARTITION BY device ORDER BY value) AS cnt FROM demo2 ORDER BY device
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time ROWS 1 PRECEDING) AS cnt FROM demo ORDER BY device, time
SELECT *, count(value) OVER (PARTITION BY device ORDER BY value GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS cnt FROM demo ORDER BY device, value, time
SELECT *, count(value) OVER (PARTITION BY device ORDER BY value RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS cnt FROM demo ORDER BY device, value, time
SELECT *, sum(value) OVER (PARTITION BY device ORDER BY value) AS sum FROM demo ORDER BY device, value, time
SELECT *, first_value(value) OVER (PARTITION BY device ORDER BY value, time ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS fv FROM demo ORDER BY device, value, time
SELECT *, last_value(value) OVER (PARTITION BY device ORDER BY value, time ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS lv FROM demo ORDER BY device, value, time
SELECT *, nth_value(value, 2) OVER (PARTITION BY device ORDER BY value, time ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS nv FROM demo ORDER BY device, value, time
SELECT *, lead(value) OVER (PARTITION BY device ORDER BY time) AS ld FROM demo ORDER BY device, time
SELECT *, lead(value) OVER (PARTITION BY device ORDER BY time ROWS 1 PRECEDING) AS ld FROM demo
SELECT *, lag(value) OVER (PARTITION BY device ORDER BY time) AS lg FROM demo ORDER BY device, time
SELECT *, lag(value) OVER (PARTITION BY device ORDER BY time ROWS 1 PRECEDING) AS lg FROM demo
SELECT *, rank() OVER (PARTITION BY device ORDER BY value) AS rk FROM demo ORDER BY device, value, time
SELECT *, dense_rank() OVER (PARTITION BY device ORDER BY value) AS rk FROM demo ORDER BY device, value, time
SELECT *, row_number() OVER (PARTITION BY device ORDER BY value, time) AS rn FROM demo ORDER BY device, value, time
SELECT *, percent_rank() OVER (PARTITION BY device ORDER BY value) AS pr FROM demo ORDER BY device, value, time
SELECT *, cume_dist() OVER (PARTITION BY device ORDER BY value) AS cd FROM demo ORDER BY device, value, time
SELECT *, ntile(2) OVER (PARTITION BY device ORDER BY value, time) AS nt FROM demo ORDER BY device, value, time
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time ROWS -1 PRECEDING) AS cnt FROM demo
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time ROWS BETWEEN -2 PRECEDING AND -1 FOLLOWING) AS cnt FROM demo
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time ROWS BETWEEN 1 PRECEDING AND -1 FOLLOWING) AS cnt FROM demo
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time GROUPS -1 PRECEDING) AS cnt FROM demo
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time GROUPS BETWEEN -2 PRECEDING AND -1 FOLLOWING) AS cnt FROM demo
SELECT *, count(value) OVER (PARTITION BY device ORDER BY time GROUPS BETWEEN 1 PRECEDING AND -1 FOLLOWING) AS cnt FROM demo
SELECT time, device, flow, count(flow) OVER(PARTITION BY device ORDER BY flow ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS cnt FROM demo3 ORDER BY time
SELECT flow, lag(last(time)) OVER (order by flow) FROM VARIATION( DATA => (SELECT time, flow FROM demo3 WHERE device = 'd0'), COL => 'flow', DELTA => 0.0) GROUP BY flow ORDER BY flow
