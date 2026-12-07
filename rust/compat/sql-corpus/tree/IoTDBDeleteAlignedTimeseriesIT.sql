create aligned timeseries root.turbine1.d1(s1 INT64 encoding=PLAIN compression=SNAPPY, s2 INT64 encoding=PLAIN compression=SNAPPY)
INSERT INTO root.turbine1.d1(timestamp,s1,s2) ALIGNED VALUES(1,1,2)
SELECT s1 FROM root.turbine1.d1
DELETE timeseries root.turbine1.d1.s1
INSERT INTO root.turbine1.d1(timestamp,s1) ALIGNED VALUES(2,1.1)
FLUSH
SELECT s1 FROM root.turbine1.d1
create aligned timeseries root.turbine1.d1(s1 FLOAT encoding=PLAIN compression=SNAPPY, s2 INT64 encoding=PLAIN compression=SNAPPY)
INSERT INTO root.turbine1.d1(timestamp,s1,s2) ALIGNED VALUES(1,1,2)
SELECT s1 FROM root.turbine1.d1
DELETE timeseries root.turbine1.d1.s1
INSERT INTO root.turbine1.d1(timestamp,s1) ALIGNED VALUES(2,5)
FLUSH
SELECT s1 FROM root.turbine1.d1
INSERT INTO root.sg3.d1(timestamp,s1,s2) ALIGNED VALUES(1,1,2)
SHOW DEVICES root.sg3.**
DELETE timeseries root.sg3.d1.s1
DELETE timeseries root.sg3.d1.s2
INSERT INTO root.sg3.d1(timestamp,s1,s2) VALUES(1,1,2)
SHOW DEVICES root.sg3.**
SELECT * FROM root.sg3.d1
DELETE timeseries root.sg3.d1.s1
DELETE timeseries root.sg3.d1.s2
INSERT INTO root.sg3.d1(timestamp,s1,s2) ALIGNED VALUES(1,1,2)
SHOW DEVICES root.sg3.**
SELECT * FROM root.sg3.d1
flush
delete from root.sg.d1.s1 where time >= 1 and time <= 2
delete from root.sg.d1.s1 where time >= 3 and time <= 4
select count(s1) from root.sg.d1 where time >= 3 and time <= 4
create aligned timeseries root.turbine1.d1(s1 FLOAT encoding=PLAIN compression=SNAPPY, s2 INT64 encoding=PLAIN compression=SNAPPY, s4 DOUBLE encoding=PLAIN compression=SNAPPY)
INSERT INTO root.turbine1.d1(timestamp,s1,s2,s4) ALIGNED VALUES(1,1,2,4)
SELECT s4 FROM root.turbine1.d1
DELETE timeseries root.turbine1.d1.s4
INSERT INTO root.turbine1.d1(timestamp,s3,s4) ALIGNED VALUES(2,false,8.0)
FLUSH
SELECT s4 FROM root.turbine1.d1
