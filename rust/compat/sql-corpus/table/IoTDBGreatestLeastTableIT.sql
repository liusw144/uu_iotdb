CREATE DATABASE db
USE db
CREATE TABLE boolean_table(device_id STRING TAG, bool1 BOOLEAN FIELD, bool2 BOOLEAN FIELD)
CREATE TABLE number_table(device_id STRING TAG, int1 INT32 FIELD, int2 INT32 FIELD, long1 INT64 FIELD, long2 INT64 FIELD, float1 FLOAT FIELD, float2 FLOAT FIELD, double1 DOUBLE FIELD, double2 DOUBLE FIELD)
CREATE TABLE string_table(device_id STRING TAG, string1 STRING FIELD, string2 STRING FIELD, text1 TEXT FIELD, text2 TEXT FIELD)
CREATE TABLE mix_type_table(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 STRING FIELD, s7 TEXT FIELD)
CREATE TABLE null_table(device_id STRING TAG, string1 STRING FIELD, string2 STRING FIELD, int1 INT32 FIELD, int2 INT32 FIELD, double1 DOUBLE FIELD, double2 DOUBLE FIELD, timestamp1 TIMESTAMP FIELD, timestamp2 TIMESTAMP FIELD)
CREATE TABLE any_null_table(device_id STRING TAG, string1 STRING FIELD, string2 STRING FIELD, int1 INT32 FIELD, int2 INT32 FIELD, double1 DOUBLE FIELD, double2 DOUBLE FIELD, timestamp1 TIMESTAMP FIELD, timestamp2 TIMESTAMP FIELD)
INSERT INTO number_table(time, device_id, int1, int2, long1, long2, float1, float2, double1, double2) VALUES (10, 'd1', 1000000, 2000000, 1000000, 2000000, 10.1, 20.2, 10.1, 20.2)
INSERT INTO string_table(time, device_id, string1, string2, text1, text2) VALUES(10, 'd1', 'aaa', 'bbb', 'aaa', 'bbb')
INSERT INTO boolean_table(time, device_id, bool1, bool2) VALUES(10, 'd1', true, false)
INSERT INTO boolean_table(time, device_id, bool1, bool2) VALUES(20, 'd1', false, true)
INSERT INTO boolean_table(time, device_id, bool1, bool2) VALUES(30, 'd1', true, true)
INSERT INTO mix_type_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES(10, 'd1', 1, 1, 1.0, 1.0, true, 'a', 'a')
INSERT INTO null_table(time, device_id, string1, string2) VALUES(10, 'd1', null, null)
INSERT INTO any_null_table(time, device_id, string2, int2, double2, timestamp2) VALUES(10, 'd1', 'test', 10, 10.0, 10)
SELECT GREATEST(int1, int2) FROM number_table
SELECT GREATEST(long1, long2) FROM number_table
SELECT GREATEST(float1, float2) FROM number_table
SELECT GREATEST(double1, double2) FROM number_table
SELECT LEAST(int1, int2) FROM number_table
SELECT LEAST(long1, long2) FROM number_table
SELECT LEAST(float1, float2) FROM number_table
SELECT LEAST(double1, double2) FROM number_table
SELECT GREATEST(string1, string2) FROM string_table
SELECT GREATEST(text1, text2) FROM string_table
SELECT LEAST(string1, string2) FROM string_table
SELECT LEAST(text1, text2) FROM string_table
SELECT GREATEST(bool1, bool2) FROM boolean_table
SELECT LEAST(bool1, bool2) FROM boolean_table
SELECT GREATEST(string1, string2) FROM null_table
SELECT LEAST(string1, string2) FROM null_table
SELECT GREATEST(int1, int2) FROM null_table
SELECT LEAST(int1, int2) FROM null_table
SELECT GREATEST(double1, double2) FROM null_table
SELECT LEAST(double1, double2) FROM null_table
SELECT GREATEST(timestamp1, timestamp2) FROM null_table
SELECT LEAST(timestamp1, timestamp2) FROM null_table
SELECT GREATEST(string1, string2) FROM any_null_table
SELECT LEAST(string1, string2) FROM any_null_table
SELECT GREATEST(int1, int2) FROM any_null_table
SELECT LEAST(int1, int2) FROM any_null_table
SELECT GREATEST(double1, double2) FROM any_null_table
SELECT LEAST(double1, double2) FROM any_null_table
SELECT GREATEST(timestamp1, timestamp2) FROM any_null_table
SELECT LEAST(timestamp1, timestamp2) FROM any_null_table
