create database test
use test
create table table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)
create table table0(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD)
insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('1', '木兰', '3', 'A', 37.6, 111.1)
show devices from table0
count devices from table0
show devices from table1
count devices from table1
show devices from table0 where region_id between '0' and '2' and model = 'A'
count devices from table0 where region_id = '1' or plant_id like '%木兰'
show devices from table0 where region_id < plant_id offset 0 limit 1
show devices from table0 where region_id < plant_id limit 0
count devices from table0 where region_id < plant_id
count devices from table0 where substring(region_id, cast((cast(device_id as int32) - 2) as int32), 1) < plant_id
select * from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3'
show devices from table0 where region_id = '1' and plant_id in ('3', '木兰') and device_id = '3' offset 0 limit ALL
show devices from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3' offset 100000000000 limit 100000000000
count devices from table0 where region_id = '1' and plant_id in ('3', '木兰') and device_id = '3'
count devices from table0 where region_id >= '2'
show devices from table0 where region_id = '1' and plant_id in ('木兰', '5') and device_id = '3' and device_id between region_id and plant_id
show devices from table2
Show devices shall fail for non-exist table
count devices from table2
Count devices shall fail for non-exist table
count devices from table0 where a = 1
Count devices shall fail for non-exist column
create database test2
use test2
count devices from test.table0
use test
update table2 set model = '1'
Update shall fail for non-exist table
update table0 set device_id = '1'
Update shall fail for tag
update table0 set time = 1
Update shall fail for time column
update table0 set model = '1', model = '2'
Update shall fail if an attribute occurs twice
update table0 set col = '1'
Update shall fail for non-exist column
update table0 set temperature = '1'
Update shall fail for field column
update table0 set temperature = '1' where region_id = '1' and region_id = '2'
Update shall validate field column before finishing an empty update
update table0 set model = cast(device_id as int32)
Update shall fail when result type mismatch
show devices from table0 where humidity = 1
Update shall fail for non-tag/attribute columns
count devices from table0 where humidity = 1
Update shall fail for non-tag/attribute columns
update table0 set model = '1' where humidity = 1
Update shall fail for non-tag/attribute columns
update table0 set model = humidity
Update shall fail for non-tag/attribute columns
update table0 set model = time
Update shall fail for time column in value expression
update table0 set model = null where model = 'A' and model = 'B'
update table0 set model = null where model <> substring(device_id, 1, 1)
show devices from table0 where substring(region_id, 1, 1) in ('1', '2') and 1 + 1 = 2
update table0 set model = substring(device_id, 1, 1) where cast(region_id as int32) + cast(device_id as int32) = 4 and region_id = '1'
show devices from table0 where substring(region_id, 1, 1) in ('1', '2') and 1 + 1 = 2
insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('2', '5', '3', 'A', 37.6, 111.1)
show devices from table0 offset 1 limit 1
delete devices from table0 where region_id = '1' and region_id = '2'
delete devices from table0 where region_id = '1' and plant_id = '木兰'
show devices from table0
insert into table0(region_id, plant_id, device_id, model, temperature, humidity) values('1', '木兰', '3', 'A', 37.6, 111.1)
show devices from table0
select * from table0 where region_id = '1'
delete devices from table0 where time = 1
Delete devices shall fail when specifies non tag column
