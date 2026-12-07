CREATE ALIGNED TIMESERIES root.db.battery.b1(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (1, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (2, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (3, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (4, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) aligned values (5, 1, 1)
CREATE ALIGNED TIMESERIES root.db.battery.b2(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b2(time, voltage, current) aligned values (1, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) aligned values (2, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) aligned values (3, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) aligned values (4, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) aligned values (5, null, 2)
CREATE ALIGNED TIMESERIES root.db.battery.b3(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b3(time, voltage, current) aligned values (1, 3, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) aligned values (2, null, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) aligned values (3, 3, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) aligned values (4, 3, 3)
CREATE ALIGNED TIMESERIES root.db.battery.b4(voltage INT32, current FLOAT)
INSERT INTO root.db.battery.b4(time, voltage, current) aligned values (1, 4, 4)
INSERT INTO root.db.battery.b4(time, voltage, current) aligned values (2, 4, 4)
INSERT INTO root.db.battery.b4(time, voltage, current) aligned values (3, 4, null)
INSERT INTO root.db.battery.b4(time, voltage, current) aligned values (4, 4, 4)
CREATE TIMESERIES root.db.battery.b1.voltage INT32
CREATE TIMESERIES root.db.battery.b1.current FLOAT
INSERT INTO root.db.battery.b1(time, voltage, current) values (1, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) values (2, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) values (3, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) values (4, 1, 1)
INSERT INTO root.db.battery.b1(time, voltage, current) values (5, 1, 1)
CREATE TIMESERIES root.db.battery.b2.voltage INT32
CREATE TIMESERIES root.db.battery.b2.current FLOAT
INSERT INTO root.db.battery.b2(time, voltage, current) values (1, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) values (2, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) values (3, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) values (4, 2, 2)
INSERT INTO root.db.battery.b2(time, voltage, current) values (5, null, 2)
CREATE TIMESERIES root.db.battery.b3.voltage INT32
CREATE TIMESERIES root.db.battery.b3.current FLOAT
INSERT INTO root.db.battery.b3(time, voltage, current) values (1, 3, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) values (2, null, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) values (3, 3, 3)
INSERT INTO root.db.battery.b3(time, voltage, current) values (4, 3, 3)
CREATE TIMESERIES root.db.battery.b4.voltage INT32
CREATE TIMESERIES root.db.battery.b4.current FLOAT
INSERT INTO root.db.battery.b4(time, voltage, current) values (1, 4, 4)
INSERT INTO root.db.battery.b4(time, voltage, current) values (2, 4, 4)
INSERT INTO root.db.battery.b4(time, voltage, current) values (3, 4, null)
INSERT INTO root.db.battery.b4(time, voltage, current) values (4, 4, 4)
CREATE DATABASE test
USE test
CREATE VIEW view1 (battery TAG, voltage INT32 FIELD, current FLOAT FIELD) as root.db.battery.**
CREATE VIEW view2 (battery TAG, voltage INT32 FIELD FROM voltage, current_rename FLOAT FIELD FROM current) as root.db.battery.**
CREATE VIEW view3 (battery TAG, voltage INT32 FIELD FROM voltage, current_rename FLOAT FIELD FROM current) with (ttl=1) as root.db.battery.**
CREATE VIEW view4 (battery TAG, voltage INT32 FIELD FROM voltage) as root.db.battery.**
CREATE TABLE table1 (battery TAG, voltage INT32 FIELD, current FLOAT FIELD)
INSERT INTO table1 (time, battery, voltage, current) values (1, 'b1', 1, 1)
INSERT INTO table1 (time, battery, voltage, current) values (2, 'b1', 1, 1)
INSERT INTO table1 (time, battery, voltage, current) values (3, 'b1', 1, 1)
INSERT INTO table1 (time, battery, voltage, current) values (4, 'b1', 1, 1)
INSERT INTO table1 (time, battery, voltage, current) values (5, 'b1', 1, 1)
INSERT INTO table1 (time, battery, voltage, current) values (1, 'b2', 2, 2)
INSERT INTO table1 (time, battery, voltage, current) values (2, 'b2', 2, 2)
INSERT INTO table1 (time, battery, voltage, current) values (3, 'b2', 2, 2)
INSERT INTO table1 (time, battery, voltage, current) values (4, 'b2', 2, 2)
INSERT INTO table1 (time, battery, voltage, current) values (5, 'b2', null, 2)
INSERT INTO table1 (time, battery, voltage, current) values (1, 'b3', 3, 3)
INSERT INTO table1 (time, battery, voltage, current) values (2, 'b3', null, 3)
INSERT INTO table1 (time, battery, voltage, current) values (3, 'b3', 3, 3)
INSERT INTO table1 (time, battery, voltage, current) values (4, 'b3', 3, 3)
INSERT INTO table1 (time, battery, voltage, current) values (1, 'b4', 4, 4)
INSERT INTO table1 (time, battery, voltage, current) values (2, 'b4', 4, 4)
INSERT INTO table1 (time, battery, voltage, current) values (3, 'b4', 4, null)
INSERT INTO table1 (time, battery, voltage, current) values (4, 'b4', 4, 4)
flush
select * from view1
select * from table1
select time, battery, current, voltage from view1
select time, battery, current_rename, voltage from view2
select battery from view1
select battery from table1
select current from view1 where time > 1
select * from view1 fill method linear
select * from table1 fill method linear
select * from view1 fill method previous
select * from table1 fill method previous
select * from view1 fill method constant 0
select * from table1 fill method constant 0
select * from view1 where time > 1
select * from table1 where time > 1
select * from view1 where time > 1 and voltage > 1
select * from table1 where time > 1 and voltage > 1
select * from view1 where time > 1 and (voltage + current) > 1
select * from table1 where time > 1 and (voltage + current) > 1
select * from view1 where voltage is null
select * from table1 where voltage is null
select * from view1 where current is not null
select * from table1 where current is not null
select * from view1 where current > 1 and voltage > 3
select * from table1 where current > 1 and voltage > 3
select * from view1 where current > 1 or voltage > 3
select * from table1 where current > 1 or voltage > 3
select * from view1 where battery='b1' limit 1
select * from table1 where battery='b1' limit 1
select * from view1 where battery='b1' offset 1 limit 1
select * from table1 where battery='b1' offset 1 limit 1
select * from view1 where battery='b1' offset 5 limit 1
select * from table1 where battery='b1' offset 5 limit 1
select * from view1 order by battery, time limit 1
select * from table1 order by battery, time limit 1
select * from view1 order by battery, time offset 2 limit 2
select * from table1 order by battery, time offset 2 limit 2
select * from view1 order by battery, time asc limit 1
select * from table1 order by battery, time limit 1
select * from view1 order by battery, time asc offset 2 limit 2
select * from table1 order by battery, time offset 2 limit 2
select time, battery, current from view1
select time, battery, current from view1 where voltage > 1
select time, battery, current from table1 where voltage > 1
select time, battery, current from view1 where voltage > 1 and current > 3
select time, battery, current from table1 where voltage > 1 and current > 3
select time, battery, current from view1 where voltage > 1 or current > 0
select time, battery, current from table1 where voltage > 1 or current > 0
select count(*) from view1
select count(*) from table1
select count(battery) from view1
select count(battery) from table1
select count(*) from view1 where time = 1
select count(*) from table1 where time = 1
select count(*) from view1 group by battery
select count(*) from table1 group by battery
select count(*) from view1 where time > 1 group by battery
select count(*) from table1 where time > 1 group by battery
select avg(current) from view1
select avg(current) from table1
select count(*) from view1 where time = 1
select count(*) from table1 where time = 1
select count(*) from view1 group by battery
select count(*) from table1 group by battery
select count(*) from view1 where time > 1 group by battery
select count(*) from table1 where time > 1 group by battery
select count(*) from view1 group by battery having count(*) >= 5
select count(*) from table1 group by battery having count(*) >= 5
select current from view1 where current >= (select avg(current) from view1)
select current from table1 where current >= (select avg(current) from table1)
select current from view1 where battery='b1' and current >= (select avg(current) from view1 where battery='b1')
select current from table1 where battery='b1' and current >= (select avg(current) from table1 where battery='b1')
select * from view3 limit 1
select * from table1 where battery = 'b'
select count(*) from view1 where battery = 'b'
select count(*) from table1 where battery = 'b'
select * from (select time, battery as battery1 from view1 where battery = 'b1') as t1 full outer join (select time, battery as battery2 from view2 where battery = 'b') as t2 using(time)
select * from (select time, battery as battery1 from table1 where battery = 'b1') as t1 full outer join (select time, battery as battery2 from table1 where battery = 'b') as t2 using(time)
select * from (select * from view1 where battery = 'b1') join (select * from view1 where battery = 'b1' and (voltage > 0 or current > 0)) using(time)
select * from (select * from table1 where battery = 'b1') join (select * from table1 where battery = 'b1' and (voltage > 0 or current > 0)) using(time)
select time from view1 where time > 604800000
select time from table1 where time > 604800000
select time from view2 where current_rename > 1
select time from table1 where current > 1
select count(*) from view1 where time < -1
select count(*) from table1 where time < -1
select count(distinct battery) from view4 where battery = 'b1'
select count(distinct battery) from table1 where battery = 'b1'
select count(time) from view1 where time > 604800000
select count(time) from table1 where time > 604800000
select count(battery),count(time) from view1 where time > 604800000
select count(battery),count(time) from table1 where time > 604800000
select count(battery),count(time),count(current) from view1 where time > 604800000
select count(battery),count(time),count(current) from table1 where time > 604800000
select distinct battery from view1 where time > 604800000
select distinct battery from table1 where time > 604800000
select count(current) from view1 where time > 604800000 group by battery
select count(current) from table1 where time > 604800000 group by battery
select count(current) from view1 group by date_bin(2ms,time)
select count(current) from table1 group by date_bin(2ms,time)
select count(current) from view1 group by battery,date_bin(2ms,time)
select count(current) from table1 group by battery,date_bin(2ms,time)
select last(columns(*)) from view1 group by battery,date_bin(2ms,time)
select last(columns(*)) from table1 group by battery,date_bin(2ms,time)
USE test
