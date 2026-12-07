CREATE DATABASE root.test
CREATE ALIGNED TIMESERIES root.test.d1(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.d2(s1 INT32, s2 INT64)
CREATE ALIGNED TIMESERIES root.test.d3(s1 INT32, s2 INT64)
INSERT INTO root.test.d1(time,s1,s2) aligned values(1,1,10)
INSERT INTO root.test.d2(time,s1,s2) aligned values(2,2,20)
INSERT INTO root.test.d3(time,s1) aligned values(3,3)
CREATE DATABASE test
USE test
CREATE VIEW table1(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD) as root.test.**
SELECT COLUMNS(*) FROM table1 order by time
SELECT COLUMNS('^s.*') FROM table1 order by s1
SELECT COLUMNS('^b.*') FROM table1
SELECT COLUMNS('*b') FROM table1 order by s1
SELECT COLUMNS('^s(.*)') AS "series$1" FROM table1 order by series1
SELECT COLUMNS(*) AS s FROM table1 order by 1
SELECT COLUMNS('^s.*') AS "series$1" FROM table1
SELECT COLUMNS('^s.*') AS 'series$1' FROM table1
SELECT min(COLUMNS(*)) FROM table1
SELECT min(COLUMNS(*)), min(COLUMNS('^s.*')) FROM table1
SELECT min(COLUMNS('^s.*')) + max(COLUMNS('^s.*')) FROM table1
SELECT min(COLUMNS('^s.*')) + max(COLUMNS('^t.*')) FROM table1
SELECT last(time), last_by(COLUMNS(*), time) FROM table1
SELECT last(COLUMNS(*)), last_by(time,COLUMNS(*)) FROM table1
SELECT last(COLUMNS(*)) as test, last_by(time,COLUMNS(*)) FROM table1
select columns('s.*')+columns('s.*'), -columns('s.*'),columns('s.*') between 1 and 2,if(columns('s.*')>1,true,false) from table1 order by s1
select columns(*).s1 from table1
select * from table1 where columns('s.*') > any(select s1 from table1) order by s1
select trim(cast(columns('s.*') as String)),COALESCE(columns('s1.*'),1), columns(*) in (columns(*)),columns(*) is not null, columns(*) is null from table1 order by s1
select columns('d.*') like 'd_',columns(*)=columns(*) from table1 order by s1
SELECT CASE columns('s.*') WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'many' END from table1
SELECT CASE columns('s1.*') WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'many' END from table1 order by s1
select case when columns('s.*') = 1 then 'one' when columns('s.*')=2 then 'two' else 'many' end from table1 order by s1
SELECT * FROM table1 WHERE COLUMNS('^s.*') > 1
SELECT * FROM table1 WHERE COLUMNS('^s1.*') > 1 order by time
SELECT * FROM table1 WHERE COLUMNS('^b.*') > 1
SELECT * FROM table1 WHERE COLUMNS('*b') > 1
SELECT device_id, count(s1) FROM table1 HAVING COLUMNS('device_id') > 1
SELECT COLUMNS(*) FROM (SELECT s1,s1+1 from table1)
SELECT COLUMNS('s1') FROM (SELECT s1,s1+1 from table1)
