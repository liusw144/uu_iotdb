CREATE DATABASE root.ln.wf01.wt01
CREATE TIMESERIES root.ln.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.hardware WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1, 35.7, false, 11)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(2, 35.8, true, 22)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(3, 35.4, false, 33 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(4, 36.4, false, 44)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(5, 36.8, false, 55)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(10, 36.8, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(20, 37.8, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(30, 37.5, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(40, 37.4, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(50, 37.9, false, 550)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(100, 38.0, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(150, 38.8, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(200, 38.6, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(250, 38.4, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(300, 38.3, false, 550)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(400, null, null, 0)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(440, null, null, 0)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(480, null, null, 0)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(500, 38.2, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(510, 37.5, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(520, 37.4, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(530, 36.8, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(540, 37.4, false, 550)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(580, 37.8, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(590, 37.9, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(600, 36.9, true, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(610, 38.2, true, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(620, 39.2, true, 550)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1500, 9.8, false, 666)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1550, 10.2, true, 888)
flush
CREATE DATABASE root.ln.wf01.wt02
CREATE TIMESERIES root.ln.wf01.wt02.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt02.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt02.hardware WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1, 35.7, false, 11)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(2, 35.8, true, 22)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(3, 35.4, false, 33 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(4, 36.4, false, 44)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(5, 36.8, false, 55)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(10, 36.8, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(20, 37.8, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(30, 37.5, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(40, 37.4, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(50, 37.9, false, 550)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(100, 38.0, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(150, 38.8, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(200, 38.6, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(250, 38.4, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(300, 38.3, false, 550)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(400, null, null, 0)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(440, null, null, 0)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(480, null, null, 0)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(500, 38.2, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(510, 37.5, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(520, 37.4, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(530, 36.8, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(540, 37.4, false, 550)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(580, 37.8, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(590, 37.9, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(600, 36.9, true, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(610, 38.2, true, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(620, 39.2, true, 550)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1500, 9.8, false, 666)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1550, 10.2, true, 888)
flush
CREATE FUNCTION avg_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFAvg'
CREATE FUNCTION count_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFCount'
CREATE FUNCTION sum_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFSum'
SELECT count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(temperature, 1, ignoreNull=true)
SELECT __endTime, count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(temperature, 1, ignoringNul=true)
SELECT count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(status)
SELECT __endTime, count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(status)
SELECT count_udaf(hardware), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(temperature, 1, ignoreNull=false)
SELECT count_udaf(hardware), avg_udaf(temperature), sum_udaf(hardware) FROM root.ln.wf01.wt01 GROUP BY VARIATION(status, ignoreNull=false)
SELECT __endTime, count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.** GROUP BY VARIATION(temperature,1) ALIGN BY DEVICE
SELECT __endTime, count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.** GROUP BY VARIATION(status) ALIGN BY DEVICE
SELECT __endTime, count_udaf(status), avg_udaf(temperature), sum_udaf(hardware) FROM root.** GROUP BY VARIATION(temperature, 0.8) ALIGN BY DEVICE
