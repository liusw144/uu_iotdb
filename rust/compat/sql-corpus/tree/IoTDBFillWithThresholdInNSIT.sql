CREATE DATABASE root.fillTest
CREATE TIMESERIES root.fillTest.d0.s0 WITH DATATYPE=INT32, ENCODING=PLAIN
CREATE TIMESERIES root.fillTest.d0.s1 WITH DATATYPE=INT64, ENCODING=PLAIN
CREATE TIMESERIES root.fillTest.d0.s2 WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.fillTest.d0.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.fillTest.d0.s4 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.fillTest.d0.s5 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223250000000000, 1, 1, 1.0, null, 'on', true)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223260000000001, null, 2, 2.0, 2.0, null, false)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223270000000100, null, 3, null, 3.0, 'off', false)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223280000000000, 4, null, 4.0, 4.0, 'on', null)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223330000000000, 5, 5, 5.0, 5.0, 'on', true)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223340000000001, 6, null, 6.0, 6.0, null, false)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223750000000000, 7, 7, 7.0, null, 'off', false)
INSERT INTO root.fillTest.d0(timestamp,s0,s1,s2,s3,s4,s5) VALUES(1675223870000000000, 8, 8, 8.0, null, 'on', true)
