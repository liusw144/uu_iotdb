CREATE ALIGNED TIMESERIES root.db.battery.b1(current FLOAT)
INSERT INTO root.db.battery.b1(time, current) aligned values (1, 1)
CREATE TIMESERIES root.db.battery.b1.current FLOAT
INSERT INTO root.db.battery.b1(time, current) values (1, 1)
create database test
use test
CREATE VIEW view1 (battery TAG, current BLOB FIELD) as root.db.battery.**
USE test
select * from view1 where current is not null
