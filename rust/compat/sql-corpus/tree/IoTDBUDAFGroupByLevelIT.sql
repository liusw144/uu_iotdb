CREATE DATABASE root.sg1
CREATE DATABASE root.sg2
CREATE TIMESERIES root.sg1.d1.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d1.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d2.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.sg1.d2.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d1.status WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d1.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.sg2.d2.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
INSERT INTO root.sg1.d1(timestamp,status) values(150,true)
INSERT INTO root.sg1.d1(timestamp,status,temperature) values(200,false,20.71)
INSERT INTO root.sg1.d1(timestamp,status,temperature) values(600,false,71.12)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(200,false,42.66)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(300,false,46.77)
INSERT INTO root.sg1.d2(timestamp,status,temperature) values(700,true,62.15)
INSERT INTO root.sg2.d1(timestamp,status,temperature) values(100,3,88.24)
INSERT INTO root.sg2.d1(timestamp,status,temperature) values(500,5,125.5)
INSERT INTO root.sg2.d2(timestamp,temperature) values(200,105.5)
INSERT INTO root.sg2.d2(timestamp,temperature) values(800,61.22)
CREATE FUNCTION avg_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFAvg'
CREATE FUNCTION count_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFCount'
CREATE FUNCTION sum_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFSum'
SELECT avg_udaf(temperature) FROM root.sg1.* GROUP BY LEVEL=1
SELECT avg_udaf(temperature) FROM root.sg2.* GROUP BY LEVEL=1
SELECT avg_udaf(temperature) FROM root.*.* GROUP BY LEVEL=0
SELECT avg_udaf(temperature) FROM root.sg1.* GROUP BY LEVEL=1, 2
SELECT count_udaf(temperature) AS ct FROM root.sg1.d1, root.sg1.d2 GROUP BY LEVEL=1
SELECT count_udaf(temperature) AS ct FROM root.sg1.* GROUP BY LEVEL=1
SELECT count_udaf(temperature) AS ct FROM root.sg1.* GROUP BY LEVEL=2
SELECT count_udaf(temperature) AS ct FROM root.sg1.d1, root.sg2.d2 GROUP BY LEVEL=2
SELECT count_udaf(temperature) AS ct, count_udaf(temperature) AS ct2 FROM root.sg1.d1 GROUP BY LEVEL=2
SELECT count_udaf(temperature), count_udaf(status) FROM root.*.* GROUP BY LEVEL=1 SLIMIT 2
SELECT count_udaf(temperature), count_udaf(status) FROM root.*.* GROUP BY LEVEL=1 SLIMIT 2 SOFFSET 1
SELECT count_udaf(temperature), count_udaf(status) FROM root.*.* GROUP BY level=1,2 slimit 1 soffset 4
SELECT count_udaf(status),count_udaf(status) FROM root.** GROUP BY LEVEL=0
