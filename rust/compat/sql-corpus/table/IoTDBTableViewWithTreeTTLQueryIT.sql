CREATE ALIGNED TIMESERIES root.db.battery.b0(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b1(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (1, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (2, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (3, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (4, 1, 1)
CREATE TIMESERIES root.db.battery.b2.voltage INT32
CREATE TIMESERIES root.db.battery.b2.current FLOAT
INSERT INTO root.db.battery.b2(time, voltage, current) values (1, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (2, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (3, 1, 1)
INSERT INTO root.db.battery.b2(time, voltage, current) values (4, 1, 1)
CREATE ALIGNED TIMESERIES root.db.battery.b3(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b4(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b5(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b6(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b7(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b8(voltage INT32, current FLOAT)
CREATE ALIGNED TIMESERIES root.db.battery.b9(voltage INT32, current FLOAT)
flush
set ttl to root.db.battery.** 200000
set ttl to root.db.battery.b0 50000
set ttl to root.db.battery.b6 50000
CREATE DATABASE test
USE test
CREATE VIEW view1 (battery TAG, voltage INT32 FIELD, current FLOAT FIELD) as root.db.battery.**
use test
select count(*) from view1 where battery = 'b1'
select * from view1
