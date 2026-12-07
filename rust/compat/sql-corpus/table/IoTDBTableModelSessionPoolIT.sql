CREATE DATABASE test1
CREATE DATABASE test2
use test2
create table test1.table1(region_id STRING TAG, plant_id STRING TAG, device_id STRING TAG, model STRING ATTRIBUTE, temperature FLOAT FIELD, humidity DOUBLE FIELD) with (TTL=3600000)
create table table2(region_id STRING TAG, plant_id STRING TAG, color STRING ATTRIBUTE, temperature FLOAT FIELD, speed DOUBLE FIELD) with (TTL=6600000)
SHOW TABLES
SHOW TABLES
SHOW TABLES
use test2
SHOW TABLES
SHOW TABLES
