CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s2 with datatype=INT32,encoding=PLAIN
INSERT INTO root.sg.d1(time, s1, s2) VALUES (1, 1, 1)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (2, 2, 2)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (3, 3, 3)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (9, 9, 9)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (5, 5, 5)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (12, 12, 12)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (14, 14, 14)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (18, 18, 18)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (21, 21, 21)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (24, 24, 24)
CREATE FUNCTION window_start_end AS 'org.apache.iotdb.db.query.udf.example.WindowStartEnd'
