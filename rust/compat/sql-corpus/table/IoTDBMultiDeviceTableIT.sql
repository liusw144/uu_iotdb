CREATE DATABASE test
USE "test"
create table t (tag1 string tag, tag2 string tag, s0 int32 field, s1 int32 field)
flush
select * from t
use "test"
select * from t
USE "test"
DELETE FROM t WHERE tag1='fans' and time <= 100
DELETE FROM t WHERE tag1='car' and time <= 100
DELETE FROM t WHERE tag1='fans' and time >= 20050 and time < 20100
DELETE FROM t WHERE tag1='car' and time >= 20050 and time < 20100
DELETE FROM t WHERE tag1 = 'fans' and time <= 20000
DELETE FROM t WHERE tag1 = 'car' and time <= 20000
DELETE FROM t WHERE time >= 20000
