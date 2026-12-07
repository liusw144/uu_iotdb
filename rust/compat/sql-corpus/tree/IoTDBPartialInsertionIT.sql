CREATE DATABASE root.sg1
INSERT INTO root.sg1(timestamp, s0) VALUES (1, 1)
DELETE DATABASE root.sg1
CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 datatype=text
CREATE TIMESERIES root.sg.d1.s2 datatype=double
INSERT INTO root.sg.d1(time,s1,s2) VALUES(100,'test','test')
SELECT s1 FROM root.sg.d1
SELECT s2 FROM root.sg.d1
SELECT * FROM root.sg1.d1
