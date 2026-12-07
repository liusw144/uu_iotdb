CREATE DATABASE test
USE test
CREATE TABLE vehicle (device_id string tag, s1 INT32 field, s2 INT64 field)
insert into vehicle(time, device_id, s1, s2) values (1, 'd0', 1, 1)
insert into vehicle(time, device_id, s1, s2) values (2, 'd0', null, 2)
insert into vehicle(time, device_id, s1, s2) values (3, 'd0', 3, 3)
insert into vehicle(time, device_id, s1) values (5, 'd1', 4)
FLUSH
CLEAR ATTRIBUTE CACHE
select * from split('1,2,3,4,5')
select * from table(split('1,2,3,4,5'))
select * from split('1+2+3+4+5','\+')
select * from table(split('1+2+3+4+5','\+'))
select * from split(INPUT=>'1-2-3-4-5',split=>'-')
select * from table(split(INPUT=>'1-2-3-4-5',split=>'-'))
select * from TABLE(SPLIT('1,2,4,5')) a(o1) join TABLE(SPLIT('2、3、4', '、')) b(o2) on a.o1=b.o2
select * from SPLIT('1,2,4,5') a(o1) join TABLE(SPLIT('2、3、4', '、')) b(o2) on a.o1=b.o2
select * from TABLE(repeat1(TABLE(vehicle), 2)) order by time,repeat_index
select * from repeat1(vehicle, 2) order by time,repeat_index
select * from TABLE(repeat2(TABLE(select time, device_id, s1 from vehicle), 2)) order by time
select * from repeat2((select time, device_id, s1 from vehicle), 2) order by time
USE test
select * from TABLE(REPEAT(TABLE(select * from TABLE(EXCLUDE(TABLE(vehicle), 's2'))), 3)) a JOIN TABLE(SPLIT('1,4,6,8,10')) b ON a.s1=CAST(b.output AS INT32)ORDER BY time
select * from REPEAT((select * from EXCLUDE(vehicle, 's2')), 3) a JOIN SPLIT('1,4,6,8,10') b ON a.s1=CAST(b.output AS INT32)ORDER BY time
select device_id, sum(s1) as sum from TABLE(REPEAT(TABLE(select * from vehicle where time>1), 3)) GROUP BY device_id ORDER BY device_id
select device_id, sum(s1) as sum from REPEAT((select * from vehicle where time>1), 3) GROUP BY device_id ORDER BY device_id
select * from MY_SELECT(vehicle PARTITION BY device_id, 's1') ORDER BY device_id
SELECT * FROM repeat(N=>2)
SELECT * FROM repeat(vehicle, N=>2)
SELECT * FROM repeat(2, vehicle)
SELECT * FROM repeat(DATA=>vehicle, N=>vehicle)
SELECT * FROM repeat(DATA=>vehicle, N=>1, N=>2)
SELECT * FROM repeat(DATA=>vehicle, DATA=>vehicle)
SELECT * FROM repeat(DATA=>vehicle, NUM=>3)
SELECT * FROM repeat(DATA=>vehicle PARTITION BY device_id, NUM=>3)
SELECT * FROM repeat(DATA=>vehicle ORDER BY time, NUM=>3)
SELECT * FROM error(vehicle, 0)
SELECT * FROM error(vehicle, 1)
SELECT * FROM error(vehicle, 2)
SELECT * FROM error(vehicle, 3)
SELECT * FROM error(vehicle, 4)
SELECT * FROM not_register(vehicle, 4)
