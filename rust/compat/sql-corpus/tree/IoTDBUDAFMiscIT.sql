CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.sg.d1(time, s1, s2) VALUES(1, 1, 1)
INSERT INTO root.sg.d1(time, s1, s2) VALUES(2, 2, 2)
INSERT INTO root.sg.d1(time, s1, s2) VALUES(3, 3, 3)
flush
CREATE FUNCTION udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFCount'
CREATE FUNCTION udf AS 'org.apache.iotdb.db.query.udf.example.Adder'
SELECT udaf(udf(s1, s2)) AS res FROM root.sg.d1
SELECT udaf(s1) + udaf(s2) AS res FROM root.sg.d1
