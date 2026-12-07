CREATE DATABASE root.edge_it
CREATE TIMESERIES root.edge_it.device.s1 WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.edge_it.device(time,s1) VALUES (1,42), (2,84)
SELECT s1 FROM root.edge_it.device ORDER BY TIME
CREATE DATABASE edge_it_table
USE edge_it_table
CREATE TABLE sensor(device STRING TAG, value INT32 FIELD)
INSERT INTO sensor(time,device,value) VALUES (1,'d1',42), (2,'d2',84)
SELECT device, value FROM sensor ORDER BY time
CREATE DATABASE edge_it_concurrent
USE edge_it_concurrent
CREATE TABLE sensor(device STRING TAG, value INT32 FIELD)
INSERT INTO sensor(time,device,value) VALUES (1,'d1',42), (2,'d1',84)
USE edge_it_concurrent
SELECT sum(value) FROM sensor
SELECT value FROM sensor WHERE device='d1' ORDER BY time
CREATE TABLE sensor(device STRING TAG, value INT32 FIELD)
INSERT INTO sensor(time,device,value) VALUES (1,'d1',42),(2,'d1',84)
SELECT count(*), sum(a.value + b.value) FROM edge_it_dispatch_a.sensor a JOIN edge_it_dispatch_b.sensor b ON a.device = b.device AND a.time = b.time
LOAD CONFIGURATION
CREATE DATABASE edge_it_blob
USE edge_it_blob
CREATE TABLE payloads(device STRING TAG, payload BLOB FIELD)
SELECT payload FROM payloads
FLUSH
LOAD CONFIGURATION
SHOW VARIABLES
SHOW DATABASES
