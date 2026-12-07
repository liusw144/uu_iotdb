CREATE DATABASE db
use db
create table bit_count_normal_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bit_count_normal_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 9, 64, 1)
INSERT INTO bit_count_normal_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', 9, 8, 1)
INSERT INTO bit_count_normal_table(Time,device_id,s1,s2,s3,s4) values(3, 'd1', 'a', -7, 64, 1)
INSERT INTO bit_count_normal_table(Time,device_id,s1) values(4, 'd1', 'a')
create table bit_count_error_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bit_count_error_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 9, 64, 1)
INSERT INTO bit_count_error_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', 9, 2, 1)
INSERT INTO bit_count_error_table(Time,device_id,s1) values(3, 'd1', 'a')
create table bitwise_and_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_and_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 19, 25, 1)
INSERT INTO bitwise_and_table(Time,device_id,s1) values(2, 'd1', 'a')
create table bitwise_not_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_not_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', -12, 25, 1)
INSERT INTO bitwise_not_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', 19, 25, 1)
INSERT INTO bitwise_not_table(Time,device_id,s1,s2,s3,s4) values(3, 'd1', 'a', 25, 25, 1)
INSERT INTO bitwise_not_table(Time,device_id,s1) values(4, 'd1', 'a')
create table bitwise_or_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_or_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 19, 25, 1)
INSERT INTO bitwise_or_table(Time,device_id,s1) values(2, 'd1', 'a')
create table bitwise_xor_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_xor_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 19, 25, 1)
INSERT INTO bitwise_xor_table(Time,device_id,s1) values(2, 'd1', 'a')
create table bitwise_left_shift_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 1, 2, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', 5, 2, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(3, 'd1', 'a', 20, 0, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(4, 'd1', 'a', 42, 0, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(5, 'd1', 'a', 0, 1, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1,s2,s3,s4) values(6, 'd1', 'a', 0, 2, 1)
INSERT INTO bitwise_left_shift_table(Time,device_id,s1) values(7, 'd1', 'a')
create table bitwise_right_shift_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 8, 3, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', 9, 1, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(3, 'd1', 'a', 20, 0, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(4, 'd1', 'a', 42, 0, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(5, 'd1', 'a', 12, 64, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(6, 'd1', 'a', -45, 64, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(7, 'd1', 'a', 0, 1, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1,s2,s3,s4) values(8, 'd1', 'a', 0, 2, 1)
INSERT INTO bitwise_right_shift_table(Time,device_id,s1) values(9, 'd1', 'a')
create table bitwise_right_shift_arithmetic_table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD)
INSERT INTO bitwise_right_shift_arithmetic_table(Time,device_id,s1,s2,s3,s4) values(1, 'd1', 'a', 12, 64, 1)
INSERT INTO bitwise_right_shift_arithmetic_table(Time,device_id,s1,s2,s3,s4) values(2, 'd1', 'a', -45, 64, 1)
INSERT INTO bitwise_right_shift_arithmetic_table(Time,device_id,s1) values(3, 'd1', 'a')
select time,s2,s3,bit_count(9,64),bit_count(s2,64),bit_count(s2,s3) from bit_count_normal_table
select time,s2,s3,bit_count(9,64),bit_count(s2,64),bit_count(s2,s3) from bit_count_error_table
select time,s2,s3,bit_count(9,1),bit_count(s2,1),bit_count(s2,s3) from bit_count_error_table
select time, bit_count(s4) from bit_count_error_table
select time, bit_count(s1,s4) from bit_count_error_table
select time,s2,s3,bitwise_and(19,25),bitwise_and(s2,25),bitwise_and(s2,s3) from bitwise_and_table
select time, bitwise_and(s4) from bitwise_and_table
select time, bitwise_and(s1,s4) from bitwise_and_table
select time,s2,s3,bitwise_not(-12),bitwise_not(s2) from bitwise_not_table
select time, bitwise_not(s4) from bitwise_not_table
select time, bitwise_not(s1,s4) from bitwise_not_table
select time,s2,s3,bitwise_or(19,25),bitwise_or(s2,25),bitwise_or(s2,s3) from bitwise_or_table
select time, bitwise_or(s4) from bitwise_or_table
select time, bitwise_or(s1,s4) from bitwise_or_table
select time,s2,s3,bitwise_xor(19,25),bitwise_xor(s2,25),bitwise_xor(s2,s3) from bitwise_xor_table
select time, bitwise_xor(s4) from bitwise_xor_table
select time, bitwise_xor(s1,s4) from bitwise_xor_table
select time,s2,s3,bitwise_left_shift(1,2),bitwise_left_shift(s2,s3) from bitwise_left_shift_table
select time, bitwise_left_shift(s4) from bitwise_left_shift_table
select time, bitwise_left_shift(s1,s4) from bitwise_left_shift_table
select time,s2,s3,bitwise_right_shift(8,3),bitwise_right_shift(s2,s3) from bitwise_right_shift_table
select time, bitwise_right_shift(s4) from bitwise_right_shift_table
select time, bitwise_right_shift(s1,s4) from bitwise_right_shift_table
select time,s2,s3,bitwise_right_shift_arithmetic(19,25),bitwise_right_shift_arithmetic(s2,s3) from bitwise_right_shift_arithmetic_table
select time, bitwise_right_shift_arithmetic(s4) from bitwise_right_shift_arithmetic_table
select time, bitwise_right_shift_arithmetic(s1,s4) from bitwise_right_shift_arithmetic_table
