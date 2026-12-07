create database db
use db
create table weather(city STRING TAG, precipitation INT64 FIELD, temperature DOUBLE FIELD)
use db
create table overflow(device_id STRING TAG, value INT32 FIELD)
SELECT time, value FROM overflow
USE db
SELECT * FROM weather order by city
USE db
SELECT * FROM weather order by city asc
USE db
SELECT * FROM weather order by city desc
SELECT * FROM weather ORDER BY time, city
SELECT * FROM weather ORDER BY time, city LIMIT 100
SELECT * FROM weather ORDER BY TIME ASC, city
SELECT * FROM weather ORDER BY time ASC, city ASC LIMIT 100
SELECT * FROM weather ORDER BY time DESC, city ASC
SELECT * FROM weather ORDER BY time DESC, city LIMIT 100
SELECT * FROM weather ORDER BY time DESC, precipitation DESC, city
SELECT * FROM weather ORDER BY time DESC, precipitation DESC, city asc LIMIT 100
SELECT * FROM weather ORDER BY precipitation DESC, time DESC, city asc
SELECT * FROM weather ORDER BY precipitation DESC, time DESC, city limit 100
SELECT * FROM weather ORDER BY city ASC,time DESC
SELECT * FROM weather ORDER BY city ASC,time DESC LIMIT 100
SELECT * FROM weather ORDER BY city ASC,time ASC
SELECT * FROM weather ORDER BY city ASC,Time ASC LIMIT 100
SELECT * FROM weather ORDER BY city DESC,time DESC
SELECT * FROM weather ORDER BY city DESC,time DESC LIMIT 100
SELECT * FROM weather ORDER BY city DESC,time ASC
SELECT * FROM weather ORDER BY city DESC,time ASC LIMIT 100
SELECT * FROM weather ORDER BY time ASC,city DESC
SELECT * FROM weather ORDER BY time ASC,city DESC LIMIT 100
SELECT * FROM weather ORDER BY time ASC,city ASC
SELECT * FROM weather ORDER BY time ASC,city ASC LIMIT 100
SELECT * FROM weather ORDER BY time DESC,city DESC
SELECT * FROM weather ORDER BY time DESC,city DESC LIMIT 100
SELECT * FROM weather ORDER BY time DESC,city ASC
SELECT * FROM weather ORDER BY time DESC,city ASC LIMIT 100
use db
use db
use db
use db
use db
use db
use db
use db
use db
use db
use db
use db
create table optimize(plant_id STRING TAG, device_id STRING TAG, temperature DOUBLE FIELD, status BOOLEAN FIELD, hardware STRING FIELD)
insert into optimize(Time, plant_id, device_id, temperature, status) values(2017-11-01T00:00:00.000+08:00, 'wf01', 'wt01', 25.96, true)
insert into optimize(Time, plant_id, device_id, temperature, status) values(2017-11-01T00:01:00.000+08:00, 'wf01', 'wt01', 24.36, true)
insert into optimize(Time, plant_id, device_id, status, hardware) values(1970-01-01T08:00:00.001+08:00, 'wf02', 'wt02', true, 'v1')
insert into optimize(Time, plant_id, device_id, status, hardware) values(1970-01-01T08:00:00.002+08:00, 'wf02', 'wt02', false, 'v2')
insert into optimize(Time, plant_id, device_id, status, hardware) values(2017-11-01T00:00:00.000+08:00, 'wf02', 'wt02', false, 'v2')
insert into optimize(Time, plant_id, device_id, status, hardware) values(2017-11-01T00:01:00.000+08:00, 'wf02', 'wt02', true, 'v2')
SELECT * FROM optimize ORDER BY Time DESC,plant_id DESC,device_id desc
