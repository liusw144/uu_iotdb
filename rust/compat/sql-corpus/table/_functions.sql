CREATE DATABASE fdb
USE fdb
CREATE TABLE m (region TAG, device TAG, temp DOUBLE FIELD, note STRING FIELD)
INSERT INTO m(time, region, device, temp, note) VALUES (1000, 'us', 'd1', -10.5, 'Alpha'), (3000, 'us', 'd1', 20.0, 'beta'), (6000, 'us', 'd1', 5.5, 'Alpha'), (8000, 'eu', 'd2', -25.0, 'gamma')
SELECT abs(temp) AS a, upper(region) AS r, lower(note) AS l FROM m WHERE time = 1000
SELECT round(temp) AS rd, floor(temp) AS fl, ceil(temp) AS cl FROM m WHERE time = 1000
SELECT CASE WHEN temp > 0 THEN 'pos' ELSE 'neg' END AS s, CAST(temp AS INT32) AS ti FROM m ORDER BY time ASC
SELECT count(temp) AS c, sum(temp) AS s, min(temp) AS mn, max(temp) AS mx FROM m
SELECT first(temp, time) AS f, last(temp, time) AS l, extreme(temp) AS ex, count_if(temp > 0) AS ci, mode(region) AS md FROM m
SELECT region, count(temp) AS cnt, sum(temp) AS total, avg(temp) AS mean FROM m GROUP BY region ORDER BY region ASC
