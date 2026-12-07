CREATE DATABASE db
USE db
create table special(device_id STRING TAG, s1 DATE FIELD)
INSERT INTO special(time, device_id, s1) values(1, 'd1', '2262-04-13')
INSERT INTO special(time, device_id, s1) values(2, 'd1', '1677-09-21')
select cast(s1 as TIMESTAMP) from special where time = 1
select cast(s1 as TIMESTAMP) from special where time = 2
