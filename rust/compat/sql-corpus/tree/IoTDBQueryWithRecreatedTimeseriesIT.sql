CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s2 with datatype=INT64,encoding=PLAIN
INSERT INTO root.sg.d1(time, s1, s2) VALUES(11000, 10, 20)
FLUSH
DELETE TIMESERIES root.sg.d1.s1
CREATE TIMESERIES root.sg.d1.s1 with datatype=INT32,encoding=PLAIN
SELECT s1 FROM root.sg.d1 WHERE s1 > 10
SELECT s1 FROM root.sg.d1 WHERE s1 <= 10
