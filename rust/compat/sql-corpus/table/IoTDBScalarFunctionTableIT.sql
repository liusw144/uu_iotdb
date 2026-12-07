CREATE DATABASE db
use db
create table absTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO absTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO absTable(Time,device_id,s2) values(2, 'd1', -1)
INSERT INTO absTable(Time,device_id,s2) values(3, 'd1', -2)
INSERT INTO absTable(Time,device_id,s3) values(2, 'd1', -1)
INSERT INTO absTable(Time,device_id,s3) values(3, 'd1', -2)
INSERT INTO absTable(Time,device_id,s4) values(2, 'd1', -1.5)
INSERT INTO absTable(Time,device_id,s4) values(3, 'd1', -2.5)
INSERT INTO absTable(Time,device_id,s5) values(2, 'd1', -1.5)
INSERT INTO absTable(Time,device_id,s5) values(3, 'd1', -2.5)
create table acosTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO acosTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1, 'abcd', X'abcd')
INSERT INTO acosTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO acosTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO acosTable(Time,device_id,s4) values(2, 'd1', 0.5)
INSERT INTO acosTable(Time,device_id,s5) values(2, 'd1', 0.5)
create table asinTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO asinTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1, 'abcd', X'abcd')
INSERT INTO asinTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO asinTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO asinTable(Time,device_id,s4) values(2, 'd1', 0.5)
INSERT INTO asinTable(Time,device_id,s5) values(2, 'd1', 0.5)
create table atanTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO atanTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO atanTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO atanTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO atanTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO atanTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO atanTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO atanTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO atanTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO atanTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table ceilTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO ceilTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO ceilTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO ceilTable(Time,device_id,s2) values(3, 'd1', -2)
INSERT INTO ceilTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO ceilTable(Time,device_id,s3) values(3, 'd1', -2)
INSERT INTO ceilTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO ceilTable(Time,device_id,s4) values(3, 'd1', -2.5)
INSERT INTO ceilTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO ceilTable(Time,device_id,s5) values(3, 'd1', -2.5)
create table concatTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO concatTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO concatTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO concatTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO concatTable(Time,device_id,s1) values(4, 'd1', null)
INSERT INTO concatTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO concatTable(Time,device_id,s9) values(3, 'd1', 'efgh')
INSERT INTO concatTable(Time,device_id,s9) values(4, 'd1', 'haha')
create table cosTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO cosTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO cosTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO cosTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO cosTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO cosTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO cosTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO cosTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO cosTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO cosTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table coshTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO coshTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO coshTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO coshTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO coshTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO coshTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO coshTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO coshTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO coshTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO coshTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table degreesTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO degreesTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO degreesTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO degreesTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO degreesTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO degreesTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO degreesTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO degreesTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO degreesTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO degreesTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table endsWithTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO endsWithTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO endsWithTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO endsWithTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO endsWithTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO endsWithTable(Time,device_id,s9) values(3, 'd1', 'efgh')
create table expTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO expTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO expTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO expTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO expTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO expTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO expTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO expTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO expTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO expTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table floorTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO floorTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO floorTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO floorTable(Time,device_id,s2) values(3, 'd1', -2)
INSERT INTO floorTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO floorTable(Time,device_id,s3) values(3, 'd1', -2)
INSERT INTO floorTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO floorTable(Time,device_id,s4) values(3, 'd1', -2.5)
INSERT INTO floorTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO floorTable(Time,device_id,s5) values(3, 'd1', -2.5)
create table lengthTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO lengthTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO lengthTable(Time,device_id,s1) values(2, 'd1', 'test')
INSERT INTO lengthTable(Time,device_id,s1) values(3, 'd1', 'abcdefg')
INSERT INTO lengthTable(Time,device_id,s9) values(2, 'd1', 'test')
INSERT INTO lengthTable(Time,device_id,s9) values(3, 'd1', 'abcdefg')
create table lnTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO lnTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO lnTable(Time,device_id,s2) values(2, 'd1', 0)
INSERT INTO lnTable(Time,device_id,s2) values(3, 'd1', -3)
INSERT INTO lnTable(Time,device_id,s3) values(2, 'd1', 0)
INSERT INTO lnTable(Time,device_id,s3) values(3, 'd1', -3)
INSERT INTO lnTable(Time,device_id,s4) values(2, 'd1', 0.0)
INSERT INTO lnTable(Time,device_id,s4) values(3, 'd1', -3.5)
INSERT INTO lnTable(Time,device_id,s5) values(2, 'd1', 0.0)
INSERT INTO lnTable(Time,device_id,s5) values(3, 'd1', -3.5)
create table log10Table(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO log10Table(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO log10Table(Time,device_id,s2) values(2, 'd1', 0)
INSERT INTO log10Table(Time,device_id,s2) values(3, 'd1', -3)
INSERT INTO log10Table(Time,device_id,s3) values(2, 'd1', 0)
INSERT INTO log10Table(Time,device_id,s3) values(3, 'd1', -3)
INSERT INTO log10Table(Time,device_id,s4) values(2, 'd1', 0.0)
INSERT INTO log10Table(Time,device_id,s4) values(3, 'd1', -3.5)
INSERT INTO log10Table(Time,device_id,s5) values(2, 'd1', 0.0)
INSERT INTO log10Table(Time,device_id,s5) values(3, 'd1', -3.5)
create table lowerTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO lowerTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'ABCD', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ABCD', X'abcd')
INSERT INTO lowerTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO lowerTable(Time,device_id,s1) values(3, 'd1', 'Abcdefg')
INSERT INTO lowerTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO lowerTable(Time,device_id,s9) values(3, 'd1', 'Abcdefg')
create table radiansTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO radiansTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO radiansTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO radiansTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO radiansTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO radiansTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO radiansTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO radiansTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO radiansTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO radiansTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table regexpLikeTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO regexpLikeTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO regexpLikeTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO regexpLikeTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO regexpLikeTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO regexpLikeTable(Time,device_id,s9) values(3, 'd1', '[e-g]+')
create table signTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO signTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO signTable(Time,device_id,s2) values(2, 'd1', 0)
INSERT INTO signTable(Time,device_id,s2) values(3, 'd1', -1)
INSERT INTO signTable(Time,device_id,s3) values(2, 'd1', 0)
INSERT INTO signTable(Time,device_id,s3) values(3, 'd1', -1)
INSERT INTO signTable(Time,device_id,s4) values(2, 'd1', 0.0)
INSERT INTO signTable(Time,device_id,s4) values(3, 'd1', -1.0)
INSERT INTO signTable(Time,device_id,s5) values(2, 'd1', 0.0)
INSERT INTO signTable(Time,device_id,s5) values(3, 'd1', -1.0)
create table sinTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO sinTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO sinTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO sinTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO sinTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO sinTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO sinTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO sinTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO sinTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO sinTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table sinhTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO sinhTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO sinhTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO sinhTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO sinhTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO sinhTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO sinhTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO sinhTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO sinhTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO sinhTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table sqrtTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO sqrtTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO sqrtTable(Time,device_id,s2) values(2, 'd1', 0)
INSERT INTO sqrtTable(Time,device_id,s2) values(3, 'd1', -1)
INSERT INTO sqrtTable(Time,device_id,s3) values(2, 'd1', 0)
INSERT INTO sqrtTable(Time,device_id,s3) values(3, 'd1', -1)
INSERT INTO sqrtTable(Time,device_id,s4) values(2, 'd1', 0.0)
INSERT INTO sqrtTable(Time,device_id,s4) values(3, 'd1', -1.5)
INSERT INTO sqrtTable(Time,device_id,s5) values(2, 'd1', 0.0)
INSERT INTO sqrtTable(Time,device_id,s5) values(3, 'd1', -1.5)
create table startsWithTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO startsWithTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO startsWithTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO startsWithTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO startsWithTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO startsWithTable(Time,device_id,s9) values(3, 'd1', 'efgh')
create table strcmpTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO strcmpTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO strcmpTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO strcmpTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO strcmpTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO strcmpTable(Time,device_id,s9) values(3, 'd1', 'efgh')
create table strposTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO strposTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO strposTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO strposTable(Time,device_id,s1) values(3, 'd1', 'efgh')
INSERT INTO strposTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO strposTable(Time,device_id,s9) values(3, 'd1', 'efgh')
create table tanTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO tanTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO tanTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO tanTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO tanTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO tanTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO tanTable(Time,device_id,s4) values(2, 'd1', 1.57079632675)
INSERT INTO tanTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO tanTable(Time,device_id,s5) values(2, 'd1', 1.57079632675)
INSERT INTO tanTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table tanhTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO tanhTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO tanhTable(Time,device_id,s2) values(2, 'd1', 2)
INSERT INTO tanhTable(Time,device_id,s2) values(3, 'd1', 3)
INSERT INTO tanhTable(Time,device_id,s3) values(2, 'd1', 2)
INSERT INTO tanhTable(Time,device_id,s3) values(3, 'd1', 3)
INSERT INTO tanhTable(Time,device_id,s4) values(2, 'd1', 2.5)
INSERT INTO tanhTable(Time,device_id,s4) values(3, 'd1', 3.5)
INSERT INTO tanhTable(Time,device_id,s5) values(2, 'd1', 2.5)
INSERT INTO tanhTable(Time,device_id,s5) values(3, 'd1', 3.5)
create table trimTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO trimTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'ab', X'abcd')
INSERT INTO trimTable(Time,device_id,s1) values(2, 'd1', 'xyTestxy')
INSERT INTO trimTable(Time,device_id,s1) values(3, 'd1', ' Test ')
INSERT INTO trimTable(Time,device_id,s9) values(2, 'd1', 'xy')
INSERT INTO trimTable(Time,device_id,s9) values(3, 'd1', ' T')
create table upperTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO upperTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO upperTable(Time,device_id,s1) values(2, 'd1', 'Test')
INSERT INTO upperTable(Time,device_id,s1) values(3, 'd1', 'Abcdefg')
INSERT INTO upperTable(Time,device_id,s9) values(2, 'd1', 'Test')
INSERT INTO upperTable(Time,device_id,s9) values(3, 'd1', 'Abcdefg')
create table NoArgTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO NoArgTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', 0, 0, 0, 0, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
create table dateBinTable(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO dateBinTable(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'Test', 1, 1, 1, 1, true, '2024-01-01', 1704067200000, 'abcd', X'abcd')
INSERT INTO dateBinTable(Time,device_id,s1,s8) values(2, 'd1', 'Test', 1704070800000)
INSERT INTO dateBinTable(Time,device_id,s1,s8) values(3, 'd1', 'Test', 1704074340000)
INSERT INTO dateBinTable(Time,device_id,s1,s8) values(4, 'd1', 'Test', 1704067140000)
INSERT INTO dateBinTable(Time,device_id,s1,s8) values(5, 'd1', 'Test', -60000)
INSERT INTO dateBinTable(Time,device_id,s1,s8) values(6, 'd1', 'Test', null)
flush
select time,s2,abs(s2),s3,abs(s3),s4,abs(s4),s5,abs(s5) from absTable
select time,s3 from absTable where s3 not in (1)
select s10, s10 > x'2d' as res1, s10 <> x'2d' as res2, s10 = X'abcd' as res3 from absTable
select s7, s7 < CAST('2022-12-12' AS DATE) as res1, s7 <> CAST('2022-12-12' AS DATE) AS res2, s7 = CAST('2021-10-01' AS DATE) as res3 from absTable
select s3, s7 from absTable where s7 in (CAST('2021-10-01' AS DATE), CAST('2021-10-02' AS DATE))
select s2, s8 from absTable where s8 IN (CAST('2021-10-01T08:00:00.000+08:00' AS TIMESTAMP), CAST('2021-10-01T00:00:00.000Z' AS TIMESTAMP))
select s2, s8 from absTable where s8=CAST('2021-10-01T08:00:00.000+08:00' AS TIMESTAMP)
select s2, s8 from absTable where s8=2021-10-01T08:00:00.000+08:00
select s2,abs(s2,1) from absTable
select s1,abs(s1) from absTable
select s6,abs(s6) from absTable
select s7,abs(s7) from absTable
select s9,abs(s9) from absTable
select s10,abs(s10) from absTable
select s7, s7 < '2022-12-12', s7 <> '2022-12-12', s7 = '2021-10-01' from absTable
select CAST(s1 AS INT32) from absTable
select time,acos(s2),acos(s3),acos(s4),acos(s5) from acosTable
select s2,acos(s2,1) from acosTable
select s1,acos(s1) from acosTable
select s6,acos(s6) from acosTable
select s7,acos(s7) from acosTable
select s9,acos(s9) from acosTable
select s10,acos(s10) from acosTable
select time,asin(s2),asin(s3),asin(s4),asin(s5) from asinTable
select s2,asin(s2,1) from asinTable
select s1,asin(s1) from asinTable
select s6,asin(s6) from asinTable
select s7,asin(s7) from asinTable
select s9,asin(s9) from asinTable
select s10,asin(s10) from asinTable
select time,atan(s2),atan(s3),atan(s4),atan(s5) from atanTable
select s2,atan(s2,1) from atanTable
select s1,atan(s1) from atanTable
select s6,atan(s6) from atanTable
select s7,atan(s7) from atanTable
select s9,atan(s9) from atanTable
select s10,atan(s10) from atanTable
select time,ceil(s2),ceil(s3),ceil(s4),ceil(s5) from ceilTable
select s2,ceil(s2,1) from ceilTable
select s1,ceil(s1) from ceilTable
select s6,ceil(s6) from ceilTable
select s7,ceil(s7) from ceilTable
select s9,ceil(s9) from ceilTable
select s10,ceil(s10) from ceilTable
select time,s1,concat(s1,'es'),s9,concat(s9,'es') from concatTable
select time,s1,concat('es',s1),s9,concat('es',s9) from concatTable
select time,s1,s9,concat(s1,s9) from concatTable
select time,s1,s9,concat('header',s1,'body',s9,'tail') from concatTable
select s1,concat(s1) from concatTable
select s2,concat(s2, 'es') from concatTable
select s3,concat(s3, 'es') from concatTable
select s4,concat(s4, 'es') from concatTable
select s5,concat(s5, 'es') from concatTable
select s6,concat(s6, 'es') from concatTable
select s7,concat(s7, 'es') from concatTable
select s8,concat(s8, 'es') from concatTable
select s10,concat(s10, 'es') from concatTable
select time,cos(s2),cos(s3),cos(s4),cos(s5) from cosTable
select s2,cos(s2,1) from cosTable
select s1,cos(s1) from cosTable
select s6,cos(s6) from cosTable
select s7,cos(s7) from cosTable
select s9,cos(s9) from cosTable
select s10,cos(s10) from cosTable
select time,cosh(s2),cosh(s3),cosh(s4),cosh(s5) from coshTable
select s2,cosh(s2,1) from coshTable
select s1,cosh(s1) from coshTable
select s6,cosh(s6) from coshTable
select s7,cosh(s7) from coshTable
select s9,cosh(s9) from coshTable
select s10,cosh(s10) from coshTable
select time,degrees(s2),degrees(s3),degrees(s4),degrees(s5) from degreesTable
select s2,degrees(s2,1) from degreesTable
select s1,degrees(s1) from degreesTable
select s6,degrees(s6) from degreesTable
select s7,degrees(s7) from degreesTable
select s9,degrees(s9) from degreesTable
select s10,degrees(s10) from degreesTable
select time,s1,ends_with(s1,'gh'),s9,ends_with(s9,'gh') from endsWithTable
select time,s1,s9,ends_with(s1,s9) from endsWithTable
select s1,ends_with(s1, 'es', 'ab') from endsWithTable
select s1,ends_with(s1) from endsWithTable
select s2,ends_with(s2, 'es') from endsWithTable
select s3,ends_with(s3, 'es') from endsWithTable
select s4,ends_with(s4, 'es') from endsWithTable
select s5,ends_with(s5, 'es') from endsWithTable
select s6,ends_with(s6, 'es') from endsWithTable
select s7,ends_with(s7, 'es') from endsWithTable
select s8,ends_with(s8, 'es') from endsWithTable
select s10,ends_with(s10, 'es') from endsWithTable
select time,exp(s2),exp(s3),exp(s4),exp(s5) from expTable
select s2,exp(s2,1) from expTable
select s1,exp(s1) from expTable
select s6,exp(s6) from expTable
select s7,exp(s7) from expTable
select s9,exp(s9) from expTable
select s10,exp(s10) from expTable
select time,floor(s2),floor(s3),floor(s4),floor(s5) from floorTable
select s2,floor(s2,1) from floorTable
select s1,floor(s1) from floorTable
select s6,floor(s6) from floorTable
select s7,floor(s7) from floorTable
select s9,floor(s9) from floorTable
select s10,floor(s10) from floorTable
select time,s1,Length(s1) from lengthTable
select time,s9,Length(s9) from lengthTable
select s1,Length(s1,1) from lengthTable
select s1,Length(s2) from lengthTable
select s1,Length(s3) from lengthTable
select s1,Length(s4) from lengthTable
select s1,Length(s5) from lengthTable
select s1,Length(s6) from lengthTable
select s1,Length(s7) from lengthTable
select s1,Length(s8) from lengthTable
select time,ln(s2),ln(s3),ln(s4),ln(s5) from lnTable
select s2,ln(s2,1) from lnTable
select s1,ln(s1) from lnTable
select s6,ln(s6) from lnTable
select s7,ln(s7) from lnTable
select s9,ln(s9) from lnTable
select s10,ln(s10) from lnTable
select time,log10(s2),log10(s3),log10(s4),log10(s5) from log10Table
select s2,log10(s2,1) from log10Table
select s1,log10(s1) from log10Table
select s6,log10(s6) from log10Table
select s7,log10(s7) from log10Table
select s9,log10(s9) from log10Table
select s10,log10(s10) from log10Table
select time,s1,lower(s1),s9,lower(s9) from lowerTable
select s1,lower(s1, 1) from lowerTable
select s2,lower(s2) from lowerTable
select s3,lower(s3) from lowerTable
select s4,lower(s4) from lowerTable
select s5,lower(s5) from lowerTable
select s6,lower(s6) from lowerTable
select s7,lower(s7) from lowerTable
select s8,lower(s8) from lowerTable
select s10,lower(s10) from lowerTable
select time,radians(s2),radians(s3),radians(s4),radians(s5) from radiansTable
select s2,radians(s2,1) from radiansTable
select s1,radians(s1) from radiansTable
select s6,radians(s6) from radiansTable
select s7,radians(s7) from radiansTable
select s9,radians(s9) from radiansTable
select s10,radians(s10) from radiansTable
select time,s1,regexp_like(s1,'^abcd$'),s9,regexp_like(s9,'[a-h]+') from regexpLikeTable
select time,s1,s9,regexp_like(s1,s9) from regexpLikeTable
select s1,regexp_like(s1, 'es', 'ab') from regexpLikeTable
select s1,regexp_like(s1) from regexpLikeTable
select s2,regexp_like(s2, 'es') from regexpLikeTable
select s3,regexp_like(s3, 'es') from regexpLikeTable
select s4,regexp_like(s4, 'es') from regexpLikeTable
select s5,regexp_like(s5, 'es') from regexpLikeTable
select s6,regexp_like(s6, 'es') from regexpLikeTable
select s7,regexp_like(s7, 'es') from regexpLikeTable
select s8,regexp_like(s8, 'es') from regexpLikeTable
select s10,regexp_like(s10, 'es') from regexpLikeTable
select time,s2,sign(s2),s3,sign(s3),s4,sign(s4),s5,sign(s5) from signTable
select s2,sign(s2,1) from signTable
select s1,sign(s1) from signTable
select s6,sign(s6) from signTable
select s7,sign(s7) from signTable
select s9,sign(s9) from signTable
select s10,sign(s10) from signTable
select time,sin(s2),sin(s3),sin(s4),sin(s5) from sinTable
select s2,sin(s2,1) from sinTable
select s1,sin(s1) from sinTable
select s6,sin(s6) from sinTable
select s7,sin(s7) from sinTable
select s9,sin(s9) from sinTable
select s10,sin(s10) from sinTable
select time,sinh(s2),sinh(s3),sinh(s4),sinh(s5) from sinhTable
select s2,sinh(s2,1) from sinhTable
select s1,sinh(s1) from sinhTable
select s6,sinh(s6) from sinhTable
select s7,sinh(s7) from sinhTable
select s9,sinh(s9) from sinhTable
select s10,sinh(s10) from sinhTable
select time,sqrt(s2),sqrt(s3),sqrt(s4),sqrt(s5) from sqrtTable
select s2,sqrt(s2,1) from sqrtTable
select s1,sqrt(s1) from sqrtTable
select s6,sqrt(s6) from sqrtTable
select s7,sqrt(s7) from sqrtTable
select s9,sqrt(s9) from sqrtTable
select s10,sqrt(s10) from sqrtTable
select time,s1,starts_with(s1,'Te'),s9,starts_with(s9,'Te') from startsWithTable
select time,s1,s9,starts_with(s1,s9) from startsWithTable
select s1,starts_with(s1, 'es', 'ab') from startsWithTable
select s1,starts_with(s1) from startsWithTable
select s2,starts_with(s2, 'es') from startsWithTable
select s3,starts_with(s3, 'es') from startsWithTable
select s4,starts_with(s4, 'es') from startsWithTable
select s5,starts_with(s5, 'es') from startsWithTable
select s6,starts_with(s6, 'es') from startsWithTable
select s7,starts_with(s7, 'es') from startsWithTable
select s8,starts_with(s8, 'es') from startsWithTable
select s10,starts_with(s10, 'es') from startsWithTable
select time,s1,strcmp(s1,'efgh'),s9,strcmp(s9,'ab') from strcmpTable
select time,s1,s9,strcmp(s1,s9) from strcmpTable
select s1,strcmp(s1, 'es', 'ab') from strcmpTable
select s1,strcmp(s1) from strcmpTable
select s2,strcmp(s2, 'es') from strcmpTable
select s3,strcmp(s3, 'es') from strcmpTable
select s4,strcmp(s4, 'es') from strcmpTable
select s5,strcmp(s5, 'es') from strcmpTable
select s6,strcmp(s6, 'es') from strcmpTable
select s7,strcmp(s7, 'es') from strcmpTable
select s8,strcmp(s8, 'es') from strcmpTable
select s10,strcmp(s10, 'es') from strcmpTable
select time,s1,strpos(s1,'es'),s9,strpos(s9,'es') from strposTable
select time,s1,s9,strpos(s1,s9) from strposTable
select s1,strpos(s1, 'es', 'ab') from strposTable
select s1,strpos(s1) from strposTable
select s2,strpos(s2, 'es') from strposTable
select s3,strpos(s3, 'es') from strposTable
select s4,strpos(s4, 'es') from strposTable
select s5,strpos(s5, 'es') from strposTable
select s6,strpos(s6, 'es') from strposTable
select s7,strpos(s7, 'es') from strposTable
select s8,strpos(s8, 'es') from strposTable
select s10,strpos(s10, 'es') from strposTable
select time,tan(s2),tan(s3),tan(s4),tan(s5) from tanTable
select s2,tan(s2,1) from tanTable
select s1,tan(s1) from tanTable
select s6,tan(s6) from tanTable
select s7,tan(s7) from tanTable
select s9,tan(s9) from tanTable
select s10,tan(s10) from tanTable
select time,tanh(s2),tanh(s3),tanh(s4),tanh(s5) from tanhTable
select s2,tanh(s2,1) from tanhTable
select s1,tanh(s1) from tanhTable
select s6,tanh(s6) from tanhTable
select s7,tanh(s7) from tanhTable
select s9,tanh(s9) from tanhTable
select s10,tanh(s10) from tanhTable
select time,s1,trim(LEADING FROM s1),s9,trim(s9) from trimTable
select time,s1,trim(s1, 'axd'),s9,trim('ax' FROM s9) from trimTable
select time,s1,s9,trim(BOTH s9 FROM s1), trim(TRAILING s9 FROM s1)from trimTable
select s2,trim(s2, 'es') from trimTable
select s3,trim(s3, 'es') from trimTable
select s4,trim(s4, 'es') from trimTable
select s5,trim(s5, 'es') from trimTable
select s6,trim(s6, 'es') from trimTable
select s7,trim(s7, 'es') from trimTable
select s8,trim(s8, 'es') from trimTable
select s10,trim(s10, 'es') from trimTable
select time,s1,upper(s1),s9,upper(s9) from upperTable
select s1,upper(s1, 1) from upperTable
select s2,upper(s2) from upperTable
select s3,upper(s3) from upperTable
select s4,upper(s4) from upperTable
select s5,upper(s5) from upperTable
select s6,upper(s6) from upperTable
select s7,upper(s7) from upperTable
select s8,upper(s8) from upperTable
select s10,upper(s10) from upperTable
select time, s2 + pi(), s3 + pi(), s4 + pi(), s5 + pi() from NoArgTable
select s2,pi(s2) from NoArgTable
select time, s2 + e(), s3 + e(), s4 + e(), s5 + e() from NoArgTable
select s1,e(s1) from NoArgTable
select time,s1,s8,date_bin(1H, s8) from dateBinTable
select time,s8,date_bin(1W, s8) from dateBinTable
select time,s1,s8,date_bin(1H,s8,0,0) from dateBinTable
select time,s1,s8,date_bin(1H,s1) from dateBinTable
select time,s1,s8,date_bin(1MONTH 1DAY,s8) from dateBinTable
