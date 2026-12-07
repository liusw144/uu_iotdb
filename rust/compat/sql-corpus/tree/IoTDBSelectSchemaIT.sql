insert into root.sg.d1(time, s1, s2, s3) values (1, 1, 2, 3.0)
CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s2 with datatype=INT64,encoding=PLAIN
CREATE TIMESERIES root.sg.d1.s3 with datatype=DOUBLE,encoding=PLAIN
