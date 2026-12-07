CREATE DATABASE test
USE test
create table demo (device string tag, value double field)
insert into demo values (2021-01-01T09:05:00, 'd1', 3)
insert into demo values (2021-01-01T09:07:00, 'd1', 5)
insert into demo values (2021-01-01T09:09:00, 'd1', 3)
insert into demo values (2021-01-01T09:10:00, 'd1', 1)
insert into demo values (2021-01-01T09:08:00, 'd2', 2)
insert into demo values (2021-01-01T09:15:00, 'd2', 4)
create table stock_rank_cases (symbol string tag, amplitude float field, close_hfq float field, ma_3 float field, ma_5 float field, ma_13 float field, ma_64 float field, ma_120 float field)
insert into stock_rank_cases values (2026-03-20T00:00:00.000+08:00, '600000', 0.023391813, 131.21382, 129.4694, 127.74202, 136.61397, 146.17342, 124.21007)
insert into stock_rank_cases values (2026-03-27T00:00:00.000+08:00, '600000', 0.03696498, 127.89519, 130.02252, 128.07388, 134.97429, 146.16643, 124.58377)
insert into stock_rank_cases values (2026-04-03T00:00:00.000+08:00, '600000', 0.045908183, 129.17159, 129.42686, 129.095, 133.40334, 146.23744, 124.978065)
insert into stock_rank_cases values (2026-04-10T00:00:00.000+08:00, '600000', 0.03063241, 126.23586, 127.76755, 129.095, 130.89963, 146.24904, 125.36582)
insert into stock_rank_cases values (2026-04-17T00:00:00.000+08:00, '600000', 0.03943377, 125.85294, 127.0868, 128.07388, 129.25014, 146.22755, 125.76035)
insert into stock_rank_cases values (2026-04-24T00:00:00.000+08:00, '600000', 0.048681542, 120.61971, 124.236176, 125.955055, 127.688995, 146.10107, 126.11027)
insert into stock_rank_cases values (2026-05-01T00:00:00.000+08:00, '600000', 0.026455026, 118.32219, 121.59828, 124.04046, 126.47151, 145.88837, 126.43706)
insert into stock_rank_cases values (2026-05-08T00:00:00.000+08:00, '600000', 0.025889968, 115.769394, 118.2371, 121.36002, 125.51912, 145.69579, 126.736595)
insert into stock_rank_cases values (2026-05-15T00:00:00.000+08:00, '600000', 0.033076074, 115.769394, 116.62032, 119.26673, 124.48818, 145.48964, 127.05406)
create table stock_rank_date_cases (symbol string tag, amplitude float field, close_hfq float field, ma_5 float field, ma_64 float field, ma_120 float field)
insert into stock_rank_date_cases values (2026-04-17, '600000', 0.03943377, 125.85294, 128.07388, 146.22755, 125.76035)
insert into stock_rank_date_cases values (2026-04-24, '600000', 0.048681542, 120.61971, 125.955055, 146.10107, 126.11027)
insert into stock_rank_date_cases values (2026-05-01, '600000', 0.026455026, 118.32219, 124.04046, 145.88837, 126.43706)
insert into stock_rank_date_cases values (2026-05-08, '600000', 0.025889968, 115.769394, 121.36002, 145.69579, 126.736595)
insert into stock_rank_date_cases values (2026-05-15, '600000', 0.033076074, 115.769394, 119.26673, 145.48964, 127.05406)
FLUSH
CLEAR ATTRIBUTE CACHE
SELECT *, a + min(value) OVER (PARTITION BY device ORDER BY value) as b FROM (SELECT *, max(value) OVER (PARTITION BY device ORDER BY value) as a FROM demo) ORDER BY device, time
SELECT *, min(value) OVER (PARTITION BY device) as p1, sum(value) OVER (PARTITION BY device, value) as p2 FROM demo ORDER BY device, time
SELECT *, rank() OVER (PARTITION BY device ORDER BY "time") AS rank_time, rank() OVER (PARTITION BY device ORDER BY value) AS rank_value FROM demo ORDER BY device, "time"
SELECT *, rank() OVER (ORDER BY "time" DESC) AS rank_time_desc, rank() OVER (ORDER BY value) AS rank_value, rank() OVER (ORDER BY "time") AS rank_time_asc FROM demo ORDER BY "time"
SELECT "time", ma_3, ma_13, ma_120, rank() OVER (ORDER BY ma_3) AS rank_m3, rank() OVER (ORDER BY ma_13) AS rank_ma13, rank() OVER (ORDER BY ma_120) AS rank_ma120 FROM stock_rank_cases WHERE "time" >= 2026-03-20T00:00:00.000+08:00 AND "time" <= 2026-04-03T00:00:00.000+08:00 AND symbol = '600000' ORDER BY "time"
SELECT "time", amplitude, close_hfq, rank() OVER (ORDER BY amplitude DESC) AS rank_amplitude, rank() OVER (ORDER BY close_hfq DESC) AS rank_close_hfq FROM stock_rank_cases WHERE "time" >= 2026-04-11T00:00:00.000+08:00 AND symbol = '600000' ORDER BY "time"
SELECT "time", amplitude, close_hfq, rank() OVER (ORDER BY "time" DESC) AS rank_time_desc, rank() OVER (ORDER BY amplitude) AS rank_amplitude, rank() OVER (ORDER BY "time") AS rank_time_asc, rank() OVER (ORDER BY close_hfq) AS rank_close_hfq FROM stock_rank_cases WHERE "time" >= 2026-04-11T00:00:00.000+08:00 AND symbol = '600000' ORDER BY "time"
SELECT "time", amplitude, close_hfq, ma_5, ma_64, ma_120, rank() OVER (ORDER BY "time") AS rank_time, rank() OVER (ORDER BY amplitude DESC) AS rank_amplitude, rank() OVER (ORDER BY close_hfq DESC) AS rank_close_hfq, rank() OVER (ORDER BY ma_5) AS rank_ma5, rank() OVER (ORDER BY ma_64 DESC) AS rank_ma64, rank() OVER (ORDER BY ma_120) AS rank_ma120 FROM stock_rank_cases WHERE "time" >= 2026-04-11T00:00:00.000+08:00 AND symbol = '600000' ORDER BY "time"
SELECT "time", amplitude, close_hfq, ma_5, ma_64, ma_120, rank() OVER (ORDER BY "time") AS rank_time, rank() OVER (ORDER BY amplitude DESC) AS rank_amplitude, rank() OVER (ORDER BY close_hfq DESC) AS rank_close_hfq, rank() OVER (ORDER BY ma_5) AS rank_ma5, rank() OVER (ORDER BY ma_64 DESC) AS rank_ma64, rank() OVER (ORDER BY ma_120) AS rank_ma120 FROM stock_rank_date_cases WHERE "time" >= 2026-04-11 AND symbol = '600000' ORDER BY "time"
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY device ORDER BY value, time) as rn FROM demo) WHERE rn <= 2 ORDER BY device, time
SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY device ORDER BY value, time) as rn FROM demo) ORDER BY device, time LIMIT 2
SELECT *, row_number() OVER (PARTITION BY device) AS rn FROM demo ORDER BY device, time
SELECT *, row_number() OVER (PARTITION BY device) AS rn FROM demo WHERE 1 = 2
