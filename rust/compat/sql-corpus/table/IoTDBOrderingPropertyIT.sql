CREATE DATABASE ordering_review
USE ordering_review
CREATE TABLE devices(tag1 STRING TAG, tag2 STRING TAG, tag3 STRING TAG, v DOUBLE FIELD)
CREATE TABLE topk(device STRING TAG, bucket STRING FIELD, v INT32 FIELD)
INSERT INTO topk(time,device,bucket,v) VALUES (1,'solo','A',50),(2,'solo','B',1),(3,'solo','A',40), (4,'solo','B',2),(5,'solo','A',30),(6,'solo','B',3)
CREATE TABLE nullable_devices(device STRING TAG, v DOUBLE FIELD)
INSERT INTO nullable_devices(time,device,v) VALUES (1,'a',1),(2,'z',2),(3,null,3)
CREATE TABLE fill_values(device STRING TAG, v DOUBLE FIELD, marker INT32 FIELD)
CREATE TABLE fill_keys(device STRING TAG, tie STRING TAG, t TIMESTAMP FIELD, marker INT32 FIELD)
INSERT INTO fill_keys(time,device,tie,t,marker) VALUES (1,'a','m',60000,1),(2,'a','z',60000,2),(3,'a','a',NULL,3), (4,'b','a',NULL,4),(5,'b','z',NULL,5), (6,NULL,'b',120000,6),(7,NULL,'a',NULL,7)
FLUSH
CLEAR ATTRIBUTE CACHE
SELECT tag2, tag3, max(tag1) AS mx, count(*) AS cnt FROM CAPACITY(DATA => devices PARTITION BY (tag1, tag2, tag3) ORDER BY time, SIZE => 3, SLIDE => 1) GROUP BY tag2, tag3 ORDER BY tag2, tag3
SELECT tag1, max(tag2) AS mx, count(*) AS cnt FROM CAPACITY(DATA => devices PARTITION BY (tag2,tag1) ORDER BY time, SIZE => 3, SLIDE => 1) GROUP BY tag1 ORDER BY tag1
SELECT tag1,tag2,time,lag(v) OVER (PARTITION BY tag1, tag2, tag3 ORDER BY time) AS prev FROM devices ORDER BY tag1, tag2, tag3, time
SELECT * FROM devices MATCH_RECOGNIZE (PARTITION BY tag1, tag2, tag3 ORDER BY time MEASURES A.v AS firstv ONE ROW PER MATCH PATTERN (A B+) DEFINE B AS B.v > A.v) AS m ORDER BY tag1 DESC, tag2, tag3, firstv DESC
SELECT time,bucket,v,rn FROM (SELECT *,row_number() OVER (PARTITION BY bucket ORDER BY v,time) AS rn FROM topk) WHERE rn <= 2 ORDER BY v,time
SELECT time,v,rn FROM (SELECT *,row_number() OVER (PARTITION BY device ORDER BY v,time) AS rn FROM topk) WHERE rn <= 2 ORDER BY v,time
SELECT device,time,count(*) OVER (PARTITION BY device ORDER BY time) AS c FROM nullable_devices ORDER BY device
SELECT device,time,count(*) OVER (PARTITION BY device ORDER BY time) AS c FROM nullable_devices FILL METHOD CONSTANT 'm' ORDER BY device,time
