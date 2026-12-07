CREATE TIMESERIES root.db.battery.b1.voltage INT32
CREATE TIMESERIES root.db.battery.b1.current FLOAT
INSERT INTO root.db.battery.b1(time, voltage, current) values (1, 1, 1)
CREATE TIMESERIES root.db.battery.b2.voltage INT32
CREATE TIMESERIES root.db.battery.b2.current FLOAT
INSERT INTO root.db.battery.b2(time, voltage, current) values (1, 2, 2)
CREATE TIMESERIES root.db.battery.b3.voltage INT32
CREATE TIMESERIES root.db.battery.b3.current FLOAT
INSERT INTO root.db.battery.b3(time, voltage, current) values (1, 3, 3)
CREATE TIMESERIES root.db.battery.b4.voltage INT32
CREATE TIMESERIES root.db.battery.b4.current FLOAT
INSERT INTO root.db.battery.b4(time, voltage, current) values (1, 4, 4)
FLUSH
CREATE DATABASE test
USE test
CREATE VIEW view1 (battery TAG, voltage INT32 FIELD, current FLOAT FIELD) as root.db.battery.**
use test
select * from view1 where battery = 'b1' or battery = 'b2' or battery = 'b3'
INSERT INTO root.db.battery.b3(time, voltage, current) aligned values (2, 1, 1)
use test
select * from view1 where (battery = 'b1' or battery = 'b2' or battery = 'b3') and time = 1
