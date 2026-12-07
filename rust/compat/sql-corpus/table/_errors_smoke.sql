Create Database
USE no_such_db
DROP DATABASE no_such_db
SHOW TABLES FROM no_such_db
DROP DATABASE information_schema
CREATE DATABASE errdb
CREATE DATABASE errdb
USE errdb
DROP TABLE no_such_tbl
DESC no_such_tbl
SELECT * FROM no_such_tbl
CREATE TABLE t1 (region TAG, model ATTRIBUTE, temp DOUBLE FIELD)
CREATE TABLE t1 (region TAG, temp DOUBLE FIELD)
CREATE TABLE t2 (a INT32 TAG)
ALTER TABLE t1 ADD COLUMN temp DOUBLE FIELD
ALTER TABLE t1 DROP COLUMN no_such_col
ALTER TABLE t1 DROP COLUMN region
UPDATE t1 SET temp = 1.0
INSERT INTO t1(time, region, temp) VALUES (1000, 'us', 'not_a_double')
DROP DATABASE errdb
