select precipitation from root.weather.London where precipitation>1667492178118 order by time offset 1 limit 1 align by device
select precipitation from root.weather.London where precipitation>1667492178118 order by precipitation offset 1 limit 1 align by device
SELECT * FROM root.db.** WHERE s1>40 ORDER BY TIME LIMIT 1 ALIGN BY DEVICE
SELECT * FROM root.db.** ORDER BY s1 DESC LIMIT 1 ALIGN BY DEVICE
SELECT * FROM root.db.** WHERE time>1 and time<3 ORDER BY device DESC LIMIT 2 ALIGN BY DEVICE
SELECT * FROM root.db.** ORDER BY time DESC OFFSET 1 LIMIT 1 ALIGN BY DEVICE
select * from root.fill.** order by time fill(linear) limit 4 align by device
CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.db.d2.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.db.d3.s1 WITH DATATYPE=INT32, ENCODING=RLE
INSERT INTO root.db.d1(timestamp,s1) VALUES(1, 1), (2, 11), (3, 111)
INSERT INTO root.db.d2(timestamp,s1) VALUES(1, 2), (2, 22), (3, 222)
INSERT INTO root.db.d3(timestamp,s1) VALUES(1, 3), (2, 33), (3, 333)
CREATE DATABASE root.fill
CREATE TIMESERIES root.fill.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.fill.d1.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.fill.d2.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.fill.d2.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.fill.d3.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.fill.d3.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
INSERT INTO root.fill.d1(timestamp,s1,s2) VALUES(1, 1, null), (2, null, 11), (3, 111, 111.1)
INSERT INTO root.fill.d2(timestamp,s1,s2) VALUES(1, 2, null), (2, 22, 22.2), (3, 222, null)
INSERT INTO root.fill.d3(timestamp,s1,s2) VALUES(1, 3, null), (2, 33, null), (3, 333, 333.3)
