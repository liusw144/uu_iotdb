create database if not exists test
use "test"
SET CONFIGURATION enable_auto_create_schema='false'
create table sg6 (tag1 string tag, s1 int64 field, s2 int64 field)
SET CONFIGURATION enable_auto_create_schema='false'
SELECT * FROM sg6
USE "test"
create table table20 (device_id string tag,attribute STRING ATTRIBUTE,boolean boolean FIELD,int32 int32 FIELD,int64 int64 FIELD,float float FIELD,double double FIELD,text text FIELD,string string FIELD,blob blob FIELD,timestamp01 timestamp FIELD,date date FIELD)
select time, device_id, attribute, boolean, int32, int64, float, double, text, string, blob, timestamp, date from table20 order by time
