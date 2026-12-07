CREATE DATABASE test
USE test
CREATE TABLE table1 (device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 TEXT FIELD)
USE test
select s1 between 1 and 2, time between 0 and 1 from table1 where time between 1 and 3
select s1 between 1 and 2 as r1, time between 0 and 1 as r2 from table1 where time between 1 and 3
select s1 between 1 and 2, time between 0 and 1 from table1 where time between 1 and 3 order by device
