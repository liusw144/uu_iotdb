CREATE DATABASE test
USE test
CREATE TABLE table1(province STRING TAG, city STRING TAG, region STRING TAG, device_id STRING TAG, color STRING ATTRIBUTE, type STRING ATTRIBUTE, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD, s7 STRING FIELD, s8 BLOB FIELD, s9 TIMESTAMP FIELD, s10 DATE FIELD)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s6,s8,s9) values (2024-09-24T06:15:30.000+00:00,'shanghai','shanghai','huangpu','d01','red','A',30,30.0,'shanghai_huangpu_red_A_d01_30', X'cafebabe30',2024-09-24T06:15:30.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s3,s4,s6,s7,s9,s10) values (2024-09-24T06:15:35.000+00:00,'shanghai','shanghai','huangpu','d01','red','A',35000,35.0,35.0,'shanghai_huangpu_red_A_d01_35','shanghai_huangpu_red_A_d01_35',2024-09-24T06:15:35.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s7,s9) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','huangpu','d01','red','A',40,40.0,true,'shanghai_huangpu_red_A_d01_40',2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s5,s9,s10) values (2024-09-24T06:15:50.000+00:00,'shanghai','shanghai','huangpu','d01','red','A',50000,false,2024-09-24T06:15:50.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s8,s9) values (2024-09-24T06:15:55.000+00:00,'shanghai','shanghai','huangpu','d01','red','A',55,55.0,X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s5,s6,s7,s9) values (2024-09-24T06:15:36.000+00:00,'shanghai','shanghai','huangpu','d02','red','BBBBBBBBBBBBBBBB',36,true,'shanghai_huangpu_red_B_d02_36','shanghai_huangpu_red_B_d02_36',2024-09-24T06:15:36.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','huangpu','d02','red','BBBBBBBBBBBBBBBB',40,40.0,'shanghai_huangpu_red_B_d02_40',2024-09-24T06:15:40.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s7,s8,s9) values (2024-09-24T06:15:50.000+00:00,'shanghai','shanghai','huangpu','d02','red','BBBBBBBBBBBBBBBB',50000,'shanghai_huangpu_red_B_d02_50',X'cafebabe50',2024-09-24T06:15:50.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s8,s9) values (2024-09-24T06:15:31.000+00:00,'shanghai','shanghai','huangpu','d03','yellow','A',31000,X'cafebabe31',2024-09-24T06:15:31.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:36.000+00:00,'shanghai','shanghai','huangpu','d03','yellow','A',36,36.0,'shanghai_huangpu_yellow_A_d03_36',2024-09-24T06:15:36.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s6,s8,s9) values (2024-09-24T06:15:41.000+00:00,'shanghai','shanghai','huangpu','d03','yellow','A',41,41.0,false,'shanghai_huangpu_yellow_A_d03_41',X'cafebabe41',2024-09-24T06:15:41.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s4,s7,s9) values (2024-09-24T06:15:46.000+00:00,'shanghai','shanghai','huangpu','d03','yellow','A',46000,46.0,'shanghai_huangpu_yellow_A_d03_46',2024-09-24T06:15:46.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s6,s9) values (2024-09-24T06:15:51.000+00:00,'shanghai','shanghai','huangpu','d03','yellow','A',51.0,'shanghai_huangpu_yellow_A_d03_51',2024-09-24T06:15:51.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s5,s7,s9,s10) values (2024-09-24T06:15:30.000+00:00,'shanghai','shanghai','huangpu','d04','yellow','BBBBBBBBBBBBBBBB',30.0,true,'shanghai_huangpu_yellow_B_d04_30',2024-09-24T06:15:30.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s9) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','huangpu','d04','yellow','BBBBBBBBBBBBBBBB',40000,2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s6,s8,s9) values (2024-09-24T06:15:55.000+00:00,'shanghai','shanghai','huangpu','d04','yellow','BBBBBBBBBBBBBBBB',55,55.0,'shanghai_huangpu_yellow_B_d04_55',X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s6,s8,s9) values (2024-09-24T06:15:30.000+00:00,'shanghai','shanghai','pudong','d05','red','A',30,30.0,'shanghai_pudong_red_A_d05_30', X'cafebabe30',2024-09-24T06:15:30.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s3,s4,s6,s7,s9,s10) values (2024-09-24T06:15:35.000+00:00,'shanghai','shanghai','pudong','d05','red','A',35000,35.0,35.0,'shanghai_pudong_red_A_d05_35','shanghai_pudong_red_A_d05_35',2024-09-24T06:15:35.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s7,s9) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','pudong','d05','red','A',40,40.0,true,'shanghai_pudong_red_A_d05_40',2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s5,s9,s10) values (2024-09-24T06:15:50.000+00:00,'shanghai','shanghai','pudong','d05','red','A',50000,false,2024-09-24T06:15:50.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s8,s9) values (2024-09-24T06:15:55.000+00:00,'shanghai','shanghai','pudong','d05','red','A',55,55.0,X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s5,s6,s7,s9) values (2024-09-24T06:15:36.000+00:00,'shanghai','shanghai','pudong','d06','red','BBBBBBBBBBBBBBBB',36,true,'shanghai_pudong_red_B_d06_36','shanghai_pudong_red_B_d06_36',2024-09-24T06:15:36.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','pudong','d06','red','BBBBBBBBBBBBBBBB',40,40.0,'shanghai_pudong_red_B_d06_40',2024-09-24T06:15:40.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s7,s8,s9) values (2024-09-24T06:15:50.000+00:00,'shanghai','shanghai','pudong','d06','red','BBBBBBBBBBBBBBBB',50000,'shanghai_pudong_red_B_d06_50',X'cafebabe50',2024-09-24T06:15:50.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s8,s9) values (2024-09-24T06:15:31.000+00:00,'shanghai','shanghai','pudong','d07','yellow','A',31000,X'cafebabe31',2024-09-24T06:15:31.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:36.000+00:00,'shanghai','shanghai','pudong','d07','yellow','A',36,36.0,'shanghai_pudong_yellow_A_d07_36',2024-09-24T06:15:36.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s6,s8,s9) values (2024-09-24T06:15:41.000+00:00,'shanghai','shanghai','pudong','d07','yellow','A',41,41.0,false,'shanghai_pudong_yellow_A_d07_41',X'cafebabe41',2024-09-24T06:15:41.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s4,s7,s9) values (2024-09-24T06:15:46.000+00:00,'shanghai','shanghai','pudong','d07','yellow','A',46000,46.0,'shanghai_pudong_yellow_A_d07_46',2024-09-24T06:15:46.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s6,s9) values (2024-09-24T06:15:51.000+00:00,'shanghai','shanghai','pudong','d07','yellow','A',51.0,'shanghai_pudong_yellow_A_d07_51',2024-09-24T06:15:51.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s5,s7,s9,s10) values (2024-09-24T06:15:30.000+00:00,'shanghai','shanghai','pudong','d08','yellow','BBBBBBBBBBBBBBBB',30.0,true,'shanghai_pudong_yellow_B_d08_30',2024-09-24T06:15:30.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s9) values (2024-09-24T06:15:40.000+00:00,'shanghai','shanghai','pudong','d08','yellow','BBBBBBBBBBBBBBBB',40000,2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s6,s8,s9) values (2024-09-24T06:15:55.000+00:00,'shanghai','shanghai','pudong','d08','yellow','BBBBBBBBBBBBBBBB',55,55.0,'shanghai_pudong_yellow_B_d08_55',X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s6,s8,s9) values (2024-09-24T06:15:30.000+00:00,'beijing','beijing','chaoyang','d09','red','A',30,30.0,'beijing_chaoyang_red_A_d09_30', X'cafebabe30',2024-09-24T06:15:30.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s3,s4,s6,s7,s9,s10) values (2024-09-24T06:15:35.000+00:00,'beijing','beijing','chaoyang','d09','red','A',35000,35.0,35.0,'beijing_chaoyang_red_A_d09_35','beijing_chaoyang_red_A_d09_35',2024-09-24T06:15:35.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s7,s9) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','chaoyang','d09','red','A',40,40.0,true,'beijing_chaoyang_red_A_d09_40',2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s5,s9,s10) values (2024-09-24T06:15:50.000+00:00,'beijing','beijing','chaoyang','d09','red','A',50000,false,2024-09-24T06:15:50.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s8,s9) values (2024-09-24T06:15:55.000+00:00,'beijing','beijing','chaoyang','d09','red','A',55,55.0,X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s5,s6,s7,s9) values (2024-09-24T06:15:36.000+00:00,'beijing','beijing','chaoyang','d10','red','BBBBBBBBBBBBBBBB',36,true,'beijing_chaoyang_red_B_d10_36','beijing_chaoyang_red_B_d10_36',2024-09-24T06:15:36.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','chaoyang','d10','red','BBBBBBBBBBBBBBBB',40,40.0,'beijing_chaoyang_red_B_d10_40',2024-09-24T06:15:40.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s7,s8,s9) values (2024-09-24T06:15:50.000+00:00,'beijing','beijing','chaoyang','d10','red','BBBBBBBBBBBBBBBB',50000,'beijing_chaoyang_red_B_d10_50',X'cafebabe50',2024-09-24T06:15:50.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s8,s9) values (2024-09-24T06:15:31.000+00:00,'beijing','beijing','chaoyang','d11','yellow','A',31000,X'cafebabe31',2024-09-24T06:15:31.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:36.000+00:00,'beijing','beijing','chaoyang','d11','yellow','A',36,36.0,'beijing_chaoyang_yellow_A_d11_36',2024-09-24T06:15:36.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s6,s8,s9) values (2024-09-24T06:15:41.000+00:00,'beijing','beijing','chaoyang','d11','yellow','A',41,41.0,false,'beijing_chaoyang_yellow_A_d11_41',X'cafebabe41',2024-09-24T06:15:41.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s4,s7,s9) values (2024-09-24T06:15:46.000+00:00,'beijing','beijing','chaoyang','d11','yellow','A',46000,46.0,'beijing_chaoyang_yellow_A_d11_46',2024-09-24T06:15:46.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s6,s9) values (2024-09-24T06:15:51.000+00:00,'beijing','beijing','chaoyang','d11','yellow','A',51.0,'beijing_chaoyang_yellow_A_d11_51',2024-09-24T06:15:51.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s5,s7,s9,s10) values (2024-09-24T06:15:30.000+00:00,'beijing','beijing','chaoyang','d12','yellow','BBBBBBBBBBBBBBBB',30.0,true,'beijing_chaoyang_yellow_B_d12_30',2024-09-24T06:15:30.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s9) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','chaoyang','d12','yellow','BBBBBBBBBBBBBBBB',40000,2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s6,s8,s9) values (2024-09-24T06:15:55.000+00:00,'beijing','beijing','chaoyang','d12','yellow','BBBBBBBBBBBBBBBB',55,55.0,'beijing_chaoyang_yellow_B_d12_55',X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s6,s8,s9) values (2024-09-24T06:15:30.000+00:00,'beijing','beijing','haidian','d13','red','A',30,30.0,'beijing_haidian_red_A_d13_30', X'cafebabe30',2024-09-24T06:15:30.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s3,s4,s6,s7,s9,s10) values (2024-09-24T06:15:35.000+00:00,'beijing','beijing','haidian','d13','red','A',35000,35.0,35.0,'beijing_haidian_red_A_d13_35','beijing_haidian_red_A_d13_35',2024-09-24T06:15:35.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s7,s9) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','haidian','d13','red','A',40,40.0,true,'beijing_haidian_red_A_d13_40',2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s5,s9,s10) values (2024-09-24T06:15:50.000+00:00,'beijing','beijing','haidian','d13','red','A',50000,false,2024-09-24T06:15:50.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s8,s9) values (2024-09-24T06:15:55.000+00:00,'beijing','beijing','haidian','d13','red','A',55,55.0,X'cafebabe55',2024-09-24T06:15:55.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s5,s6,s7,s9) values (2024-09-24T06:15:36.000+00:00,'beijing','beijing','haidian','d14','red','BBBBBBBBBBBBBBBB',36,true,'beijing_haidian_red_B_d14_36','beijing_haidian_red_B_d14_36',2024-09-24T06:15:36.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','haidian','d14','red','BBBBBBBBBBBBBBBB',40,40.0,'beijing_haidian_red_B_d14_40',2024-09-24T06:15:40.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s7,s8,s9) values (2024-09-24T06:15:50.000+00:00,'beijing','beijing','haidian','d14','red','BBBBBBBBBBBBBBBB',50000,'beijing_haidian_red_B_d14_50',X'cafebabe50',2024-09-24T06:15:50.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s8,s9) values (2024-09-24T06:15:31.000+00:00,'beijing','beijing','haidian','d15','yellow','A',31000,X'cafebabe31',2024-09-24T06:15:31.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s7,s9,s10) values (2024-09-24T06:15:36.000+00:00,'beijing','beijing','haidian','d15','yellow','A',36,36.0,'beijing_haidian_yellow_A_d15_36',2024-09-24T06:15:36.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s3,s5,s6,s8,s9) values (2024-09-24T06:15:41.000+00:00,'beijing','beijing','haidian','d15','yellow','A',41,41.0,false,'beijing_haidian_yellow_A_d15_41',X'cafebabe41',2024-09-24T06:15:41.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s4,s7,s9) values (2024-09-24T06:15:46.000+00:00,'beijing','beijing','haidian','d15','yellow','A',46000,46.0,'beijing_haidian_yellow_A_d15_46',2024-09-24T06:15:46.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s6,s9) values (2024-09-24T06:15:51.000+00:00,'beijing','beijing','haidian','d15','yellow','A',51.0,'beijing_haidian_yellow_A_d15_51',2024-09-24T06:15:51.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s3,s5,s7,s9,s10) values (2024-09-24T06:15:30.000+00:00,'beijing','beijing','haidian','d16','yellow','BBBBBBBBBBBBBBBB',30.0,true,'beijing_haidian_yellow_B_d16_30',2024-09-24T06:15:30.000+00:00,'2024-09-24')
INSERT INTO table1(time,province,city,region,device_id,color,type,s2,s9) values (2024-09-24T06:15:40.000+00:00,'beijing','beijing','haidian','d16','yellow','BBBBBBBBBBBBBBBB',40000,2024-09-24T06:15:40.000+00:00)
INSERT INTO table1(time,province,city,region,device_id,color,type,s1,s4,s6,s8,s9) values (2024-09-24T06:15:55.000+00:00,'beijing','beijing','haidian','d16','yellow','BBBBBBBBBBBBBBBB',55,55.0,'beijing_haidian_yellow_B_d16_55',X'cafebabe55',2024-09-24T06:15:55.000+00:00)
CREATE TABLE stat_table(device_id STRING TAG, s1 INT32 FIELD, s2 INT64 FIELD, s3 FLOAT FIELD, s4 DOUBLE FIELD, s5 BOOLEAN FIELD, s6 TEXT FIELD, s7 TIMESTAMP FIELD)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES (1, 'd1', 1, 1, 1.0, 1.0, true, 'a', '2026-04-13T09:15:30.000+00:00')
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES (2, 'd1', 2, 2, 2.0, 2.0, false, 'b', '2026-04-13T09:30:30.000+00:00')
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES (3, 'd1', 3, 2, 3.0, 2.0, false, 'c', '2026-04-13T09:45:30.000+00:00')
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES (4, 'd1', 4, 1, 4.0, 1.0, true, 'd', '2026-04-13T10:00:30.000+00:00')
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4, s5, s6, s7) VALUES (5, 'd1', 5, 1, 5.0, 1.0, true, 'e', '2026-04-13T10:15:30.000+00:00')
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (1, 'd2', 1, 2, 1.0, 2.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (2, 'd2', 1, 2, 1.0, 2.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (3, 'd2', 1, 2, 1.0, 2.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (4, 'd2', 1, 2, 1.0, 2.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (5, 'd2', 1, 2, 1.0, 2.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (1, 'd3', 10, 100, 10.0, 100.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (2, 'd3', 20, 200, 20.0, 200.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (1, 'd4', 42, 99, 42.0, 99.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (1, 'n1', 10, 50, 10.0, 50.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (2, 'n1', 20, 40, 20.0, 40.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (3, 'n1', 30, 30, 30.0, 30.0)
INSERT INTO stat_table(time, device_id, s2, s3, s4) VALUES (4, 'n1', 20, 20.0, 20.0)
INSERT INTO stat_table(time, device_id, s1, s3, s4) VALUES (5, 'n1', 50, 50.0, 50.0)
INSERT INTO stat_table(time, device_id, s1, s2, s3, s4) VALUES (6, 'n1', 40, 20, 40.0, 20.0)
FLUSH
CREATE TABLE rate_test(scenario STRING TAG, value_i32 INT32 FIELD, value_i64 INT64 FIELD, value_float FLOAT FIELD, value_double DOUBLE FIELD, gauge DOUBLE FIELD, sample_time INT64 FIELD, window_start INT64 FIELD, window_end INT64 FIELD, text_value STRING FIELD, bool_value BOOLEAN FIELD)
CREATE TABLE rate_int32_extreme(scenario STRING TAG, value_col INT32 FIELD, sample_time INT64 FIELD, window_start INT64 FIELD, window_end INT64 FIELD)
CREATE TABLE rate_int64_extreme(scenario STRING TAG, value_col INT64 FIELD, sample_time INT64 FIELD, window_start INT64 FIELD, window_end INT64 FIELD)
CREATE TABLE rate_merge_test(device STRING TAG, value_double DOUBLE FIELD, gauge DOUBLE FIELD, sample_time INT64 FIELD, window_start INT64 FIELD, window_end INT64 FIELD)
INSERT INTO rate_test(time,scenario,value_i32,value_i64,value_float,value_double,gauge,sample_time,window_start,window_end,text_value,bool_value) VALUES (0,'timestamp_normal',100,100,100.0,100.0,100.0,0,0,5000,'x',true),(1,'timestamp_normal',160,160,160.0,160.0,160.0,1000,0,5000,'x',true)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (100,'reset',500.0,500.0,0,0,5000),(101,'reset',580.0,580.0,1000,0,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (1000,'distributed',500.0,100.0,1000,1000,5000),(2000,'distributed',580.0,60.0,2000,1000,5000)
FLUSH
INSERT INTO rate_test(time,scenario,value_i32,value_i64,value_float,value_double,gauge,sample_time,window_start,window_end,text_value,bool_value) VALUES (2,'timestamp_normal',220,220,220.0,220.0,220.0,2000,0,5000,'x',true),(3,'timestamp_normal',280,280,280.0,280.0,280.0,3000,0,5000,'x',true),(4,'timestamp_normal',340,340,340.0,340.0,340.0,4000,0,5000,'x',true)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (102,'reset',20.0,20.0,2000,0,5000),(103,'reset',100.0,100.0,3000,0,5000),(104,'reset',180.0,180.0,4000,0,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (604800000,'distributed',20.0,80.0,3000,1000,5000),(604801000,'distributed',100.0,70.0,4000,1000,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (200,'unordered',30.0,30.0,3000,0,5000),(201,'unordered',10.0,10.0,1000,0,5000),(202,'unordered',40.0,40.0,4000,0,5000),(203,'unordered',20.0,20.0,2000,0,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (300,'two_reset',580.0,580.0,1000,0,5000),(301,'two_reset',20.0,20.0,2000,0,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (310,'single',10.0,10.0,1000,0,5000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (320,'nulls',10.0,10.0,0,0,4000),(321,'nulls',null,null,null,null,null),(322,'nulls',30.0,30.0,2000,0,4000),(323,'nulls',40.0,40.0,3000,0,4000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (330,'multiple_reset',100.0,100.0,0,0,6000),(331,'multiple_reset',150.0,150.0,1000,0,6000),(332,'multiple_reset',20.0,20.0,2000,0,6000),(333,'multiple_reset',70.0,70.0,3000,0,6000),(334,'multiple_reset',10.0,10.0,4000,0,6000),(335,'multiple_reset',40.0,40.0,5000,0,6000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (340,'zero',100.0,100.0,2000,0,10000),(341,'zero',100.0,100.0,4000,0,10000),(342,'zero',100.0,100.0,6000,0,10000),(343,'zero',100.0,100.0,8000,0,10000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (350,'zero_protection',10.0,10.0,2000,0,10000),(351,'zero_protection',100.0,100.0,4000,0,10000),(352,'zero_protection',10.0,10.0,6000,0,10000),(353,'zero_protection',30.0,30.0,8000,0,10000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (360,'threshold',11.0,11.0,1100,0,4100),(361,'threshold',21.0,21.0,2100,0,4100),(362,'threshold',31.0,31.0,3100,0,4100)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (370,'far_boundary',20.0,20.0,2000,0,10000),(371,'far_boundary',30.0,30.0,3000,0,10000),(372,'far_boundary',40.0,40.0,4000,0,10000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (380,'boundary',0.0,0.0,0,0,2000),(381,'boundary',10.0,10.0,1000,0,2000),(382,'boundary',20.0,20.0,2000,0,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (11100,'gapfill',100.0,100.0,11100,11000,12000),(11900,'gapfill',108.0,108.0,11900,11000,12000),(13100,'gapfill',120.0,120.0,13100,13000,14000),(13900,'gapfill',128.0,128.0,13900,13000,14000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (390,'negative_delta',100.0,100.0,0,0,3000),(391,'negative_delta',-10.0,-10.0,1000,0,3000),(392,'negative_delta',20.0,20.0,2000,0,3000)
INSERT INTO rate_test(time,scenario,value_double,gauge,window_start,window_end) VALUES (400,'null_time',10.0,10.0,0,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_end) VALUES (401,'null_start',10.0,10.0,0,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start) VALUES (402,'null_end',10.0,10.0,0,0)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (410,'inconsistent_window',10.0,10.0,0,0,2000),(411,'inconsistent_window',20.0,20.0,1000,100,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (420,'duplicate_time',0.0,0.0,0,0,2000),(421,'duplicate_time',10.0,10.0,1000,0,2000),(422,'duplicate_time',20.0,20.0,1000,0,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (430,'outside_before',10.0,10.0,-1,0,2000)
INSERT INTO rate_test(time,scenario,value_double,gauge,sample_time,window_start,window_end) VALUES (440,'counter_a',100.0,100.0,0,0,2000),(441,'counter_a',120.0,120.0,1000,0,2000),(450,'counter_b',1000.0,1000.0,0,0,2000),(451,'counter_b',1030.0,1030.0,1000,0,2000)
INSERT INTO rate_int32_extreme(time,scenario,value_col,sample_time,window_start,window_end) VALUES (0,'extreme',-2147483648,0,0,2000),(1,'extreme',2147483647,1000,0,2000)
INSERT INTO rate_int64_extreme(time,scenario,value_col,sample_time,window_start,window_end) VALUES (0,'extreme',-9223372036854775808,0,0,2000),(1,'extreme',9223372036854775807,1000,0,2000)
INSERT INTO rate_merge_test(time,device,value_double,gauge,sample_time,window_start,window_end) VALUES (0,'d0',0.0,0.0,0,0,8000),(1,'d1',10.0,10.0,1000,0,8000),(2,'d2',20.0,20.0,2000,0,8000),(3,'d3',30.0,30.0,3000,0,8000),(4,'d4',40.0,40.0,4000,0,8000),(5,'d5',50.0,50.0,5000,0,8000),(6,'d6',60.0,60.0,6000,0,8000),(7,'d7',70.0,70.0,7000,0,8000)
FLUSH
CLEAR ATTRIBUTE CACHE
select count(*) from table1 where device_id = 'd01'
select count('a') from table1 where device_id = 'd01'
select date_bin(5s, time), (date_bin(5s, time) + 5000) as end_time, device_id, count(*) from table1 where device_id = 'd01' group by 1,device_id order by 1
select date_bin(5s, time), (date_bin(5s, time) + 5000) as end_time, device_id, count(1) from table1 where device_id = 'd01' group by 1,device_id order by 1
select date_bin(5s, time),province,city,region,device_id, count(*) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id, count(1) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id, count(s1), count(s2), count(s3), count(s4), count(s5), count(s6), count(s7), count(s8), count(s9), count(s10) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id, count(s1), count(s2), count(s3), count(s4), count(s5), count(s6), count(s7), count(s8), count(s9), count(s10) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,device_id,count(*) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,device_id,count(1) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,count(*) from table1 group by 1,2,3 order by 1,2,3
select province,city,region,count(1) from table1 group by 1,2,3 order by 1,2,3
select province,city,count(*) from table1 group by 1,2 order by 1,2
select province,city,count(1) from table1 group by 1,2 order by 1,2
select province,count(*) from table1 group by 1 order by 1
select province,count(1) from table1 group by 1 order by 1
select count(*) from table1
select count(1) from table1
select count_if(device_id = 'd01') from table1
select count_if(true) from table1
select date_bin(5s, time), (date_bin(5s, time) + 5000) as end_time, device_id, count_if(device_id = 'd01') from table1 group by 1,device_id order by device_id, 1
select date_bin(5s, time),province,city,region,device_id,count_if(color != 'red') from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id, count_if(s1 is null), count_if(s2 < 50000), count_if(s3 > 30), count_if(s4 < 55), count_if(s5), count_if(s6 like '%pudong%'), count_if(s7 = 'shanghai_pudong_red_B_d06_36'), count_if(s8 is null), count(s9 is null), count_if(s10 is not null) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id, count_if(s1 is null), count_if(s2 < 50000), count_if(s3 > 30), count_if(s4 < 55), count_if(s5), count_if(s6 like '%pudong%'), count_if(s7 = 'shanghai_pudong_red_B_d06_36'), count_if(s8 is null), count(s9 is null), count_if(s10 is not null) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,count(s3 > 30 and s4 < 55) from table1 group by 1,2,3 order by 1,2,3
select province,count_if(s5) from table1 group by 1 order by 1
select count_if(device_id) from table1
select count_if(s5, device_id != 'd01') from table1
select device_id, color, type, avg(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by device_id, color, type
select device_id, color, type, avg(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by device_id, color, type
select date_bin(5s, time), device_id, avg(s3) from table1 where device_id = 'd01' group by 1, 2 order by 1
select date_bin(5s, time),province,city,region,device_id, avg(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id, avg(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,avg(s4) from table1 group by 1,2,3 order by 1,2,3
select province,city,avg(s4) from table1 group by 1,2 order by 1,2
select province,avg(s4) from table1 group by 1 order by 1
select avg(s4) from table1
select device_id, color, type, sum(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by device_id, color, type
select device_id, color, type, sum(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by device_id, color, type
select date_bin(5s, time), device_id, sum(s3) from table1 where device_id = 'd01' group by 1, 2 order by 1
select date_bin(5s, time),province,city,region,device_id, sum(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id, sum(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,sum(s4) from table1 group by 1,2,3 order by 1,2,3
select province,city,sum(s4) from table1 group by 1,2 order by 1,2
select province,sum(s4) from table1 group by 1 order by 1
select sum(s3) from table1
select device_id, color, type, min(time),min(s4), min(s9), min(s10) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by 1,2,3
select device_id, color, type, min(time),min(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by color,type,device_id
select date_bin(5s, time), device_id, min(time),min(s3) from table1 where device_id = 'd01' group by 1, 2 order by 2,1
select date_bin(5s, time),province,city,region,device_id,min(time),min(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id,min(time),min(s1) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id,min(time),min(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,min(time),min(s4) from table1 group by 1,2,3 order by 1,2,3
select province,city,min(time),min(s4) from table1 group by 1,2 order by 1,2
select province,min(time),min(s4) from table1 group by 1 order by 1
select min(time),min(s3) from table1
select device_id, color, type, min_by(time, s4), min(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by device_id, color, type
select device_id, color, type, min_by(time, s4), min(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by device_id, color, type
select device_id, min_by(time, s3), min(s3) from table1 where device_id = 'd01' group by date_bin(5s, time), 1 order by 2,1
select province,city,region,device_id, date_bin(5s, time),min_by(time, s4), min(s4) from table1 group by 1,2,3,4,date_bin(5s, time) order by 1,2,3,4,5
select province,city,region,device_id, date_bin(5s, time),min_by(time, s1), min(s1) from table1 group by date_bin(5s, time),1,2,3,4 order by 1,2,3,4,5
select province,city,region,device_id,min_by(time, s2), min(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select min_by(s1, s10) from table1 where s1=40
select device_id,color,type,max(time),max(s4),max(s9),max(s10) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by 1,2,3
select device_id,color,type,max(time),max(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by color,type,device_id
select date_bin(5s, time), device_id, max(time),max(s3) from table1 where device_id = 'd01' group by 1, 2 order by 2,1
select date_bin(5s, time),province,city,region,device_id,max(time),max(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id,max(time),max(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id,max(time),max(s4) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,max(time),max(s4) from table1 group by 1,2,3 order by 1,2,3
select province,city,max(time),max(s4) from table1 group by 1,2 order by 1,2
select province,max(time),max(s4) from table1 group by 1 order by 1
select max(time),max(s3) from table1
select region,max(s4 * 0.0),max(0.0 - s4) from table1 where device_id in ('d01','d07') group by region order by region
select device_id, color, type, max_by(time, s4), max(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by device_id, color, type
select device_id, color, type, max_by(time, s4), max(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by device_id, color, type
select device_id, date_bin(5s, time), max_by(time, s3), max(s3) from table1 where device_id = 'd01' group by date_bin(5s, time), 1 order by 2
select province,city,region,device_id, date_bin(5s, time),max_by(time, s4), max(s4) from table1 group by 1,2,3,4,date_bin(5s, time) order by 1,2,3,4,5
select province,city,region,device_id, date_bin(5s, time),max_by(time, s1), max(s1) from table1 group by date_bin(5s, time),1,2,3,4 order by 1,2,3,4,5
select province,city,region,device_id,max_by(time, s2), max(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select max_by(s1, s10) from table1 where s1=40
select first(time),first(s1),first(s2),first(s3),first(s4),first(s5),first(s6),first(s7),first(s8),first(s9),first(s10) from table1 where device_id = 'd01'
select date_bin(5s, time), device_id, first(time),first(s1),first(s2),first(s3),first(s4),first(s5),first(s6),first(s7),first(s8),first(s9),first(s10) from table1 where device_id = 'd01' group by 1,2 order by 1
select province,city,region,device_id,date_bin(5s, time), first(time),first(s1),first(s2),first(s3),first(s4),first(s5),first(s6),first(s7),first(s8),first(s9),first(s10) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id, first(time),first(s1),first(s2),first(s3),first(s4),first(s5),first(s6),first(s7),first(s8),first(s9),first(s10) from table1 group by 1,2,3,4 order by 1,2,3,4
select first_by(time,s2),first(s2) from table1 where device_id = 'd01'
select first_by(s2,time),first(time) from table1 where device_id = 'd01'
select date_bin(5s, time), device_id, first_by(time, s4), first(s4) from table1 where device_id = 'd01' group by 1,2 order by 1
select province,city,region,device_id,date_bin(5s, time), first_by(time,s3), first(s3) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,first_by(time,s7),first(s7) from table1 group by 1,2,3,4 order by 1,2,3,4
select city,region,device_id,first_by(s5,time,time) from table1 group by city,region,device_id order by 1,2,3
select last(time),last(s1),last(s2),last(s3),last(s4),last(s5),last(s6),last(s7),last(s8),last(s9),last(s10) from table1 where device_id = 'd01'
select device_id, last(s8) from table1 where device_id = 'd01' or device_id = 'd02' group by device_id order by device_id
select last(time),last(device_id),last(color),last(s1),last_by(time, s1),last(s2),last_by(time, s2),last(s3),last_by(time, s3),last(s4),last_by(time, s4),last(s5),last_by(time, s5) from table1 where device_id = 'd01'
select date_bin(5s, time), device_id, last(time),last(s1),last(s2),last(s3),last(s4),last(s5),last(s6),last(s7),last(s8),last(s9),last(s10) from table1 where device_id = 'd01' group by 1,2 order by 1
select province,city,region,device_id,date_bin(5s, time), last(time),last(s1),last(s2),last(s3),last(s4),last(s5),last(s6),last(s7),last(s8),last(s9),last(s10) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id, last(time),last(s1),last(s2),last(s3),last(s4),last(s5),last(s6),last(s7),last(s8),last(s9),last(s10) from table1 group by 1,2,3,4 order by 1,2,3,4
select last_by(time,s2),last(s2) from table1 where device_id = 'd01'
select last_by(s2, time),last(time) from table1 where device_id = 'd01'
select date_bin(5s, time), device_id, last_by(time, s4), last(s4) from table1 where device_id = 'd01' group by 1,2 order by 1
select province,city,region,device_id,date_bin(5s, time), first_by(time,s3), first(s3) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,last_by(time,s8),last(s8) from table1 group by 1,2,3,4 order by 1,2,3,4
select city,region,device_id,last_by(s5,time) from table1 group by city,region,device_id order by 1,2,3
select device_id, color, type, extreme(s1), extreme(s2), extreme(s4) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' group by device_id,color,type
select device_id, color, type, extreme(s3) from table1 where time >= 2024-09-24T06:15:30.000+00:00 and time <= 2024-09-24T06:15:59.999+00:00 and device_id = 'd01' and s1 >= 40 group by device_id,color, type
select date_bin(5s, time), device_id,extreme(s3) from table1 where device_id = 'd01' group by 1, 2 order by 1
select date_bin(5s, time),province,city,region,device_id,extreme(s4) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select date_bin(5s, time),province,city,region,device_id,extreme(s1) from table1 group by 1,2,3,4,5 order by 2,3,4,5,1
select province,city,region,device_id,extreme(s2) from table1 group by 1,2,3,4 order by 1,2,3,4
select province,city,region,extreme(s4) from table1 group by 1,2,3 order by 1,2,3
select province,city,extreme(s4) from table1 group by 1,2 order by 1,2
select province,extreme(s4) from table1 group by 1 order by 1
select extreme(s3) from table1
select color, count(*) from table1 group by color order by color
select type, count(*) from table1 group by 1 order by type
select color,type, count(*) from table1 group by color,type order by color,type
select color,type, date_bin(5s, time), count(*) from table1 group by 1,2,3 order by 1,2,3
select color,type, date_bin(5s, time), count(1) from table1 group by 1,2,3 order by 1,2,3
select s1, count(*) from table1 group by s1 order by s1
select province,city,region,device_id,s1,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s2,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s3,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s4,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s5,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s6,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s7,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s7,count(1) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s8,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s9,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,device_id,s10,count(*) from table1 group by 1,2,3,4,5 order by 1,2,3,4,5
select last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id='d01'
select last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id='d01'
select device_id,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by device_id order by device_id
select device_id,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by device_id order by device_id
select province,city,region,device_id,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by 1,2,3,4 order by 1,2,3,4
select province,city,region,device_id,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by 1,2,3,4 order by 1,2,3,4
select device_id,date_bin(5s,time),last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by province,city,region,device_id,date_bin(5s,time) order by device_id,date_bin(5s,time)
select device_id,date_bin(5s,time),last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by province,city,region,device_id,date_bin(5s,time) order by device_id,date_bin(5s,time)
select province,city,region,device_id,date_bin(5s,time),last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id in ('d01', 'd04', 'd09', 'd12') group by 1,2,3,4,5 order by 1,2,3,4,5
select province,city,region,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd08', 'd12', 'd13') group by 1,2,3 order by 1,2,3
select province,city,region,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd08', 'd12', 'd13') group by 1,2,3 order by 1,2,3
select province,city,region,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd08', 'd12', 'd13') group by 1,2,3 order by 1,2,3
select province,city,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd05', 'd08', 'd09', 'd12', 'd13') group by 1,2 order by 1,2
select province,city,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd05', 'd08', 'd09', 'd12', 'd13') group by 1,2 order by 1,2
select province,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd05', 'd08', 'd09', 'd12', 'd13') group by 1 order by 1
select province,last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where device_id NOT in ('d01', 'd05', 'd08', 'd09', 'd12', 'd13') group by 1 order by 1
select device_id, last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where city = 'shanghai' and type='A' group by province,city,region,device_id order by device_id
select device_id, last(time),last_by(s1,time),last_by(s2,time),last_by(s3,time),last_by(s4,time),last_by(s5,time),last_by(s6,time),last_by(s7,time),last_by(s8,time),last_by(s9,time),last_by(s10,time) from table1 where city = 'shanghai' and type='A' group by province,city,region,device_id order by device_id
SELECT ts, type, color, device_id, current_s7 FROM (SELECT type, color, device_id, last(time) as ts, last_by(s7,time) as current_s7 FROM table1 WHERE city='shanghai' GROUP BY type, color, device_id) WHERE strpos(current_s7, color) != 0 order by type, color, device_id, ts
SELECT color, device_id FROM (SELECT date_bin(5s, time), color, device_id, avg(s4) as avg_s4 FROM table1 WHERE type='A' AND (time >= 2024-09-24T06:15:30.000+00:00 AND time <= 2024-09-24T06:15:59.999+00:00) GROUP BY 1,2,3) WHERE avg_s4 > 1.0 GROUP BY color, device_id HAVING count(*) >= 2 ORDER BY color, device_id
SELECT color, device_id FROM (SELECT date_bin(5s, time), color, device_id, avg(s4) as avg_s4 FROM table1 WHERE type='A' AND (time >= 2024-09-24T06:15:30.000+00:00 AND time <= 2024-09-24T06:15:59.999+00:00) GROUP BY 1,2,3) WHERE avg_s4 > 1.0 GROUP BY color, device_id HAVING count(1) >= 2 ORDER BY color, device_id
SELECT date_bin(10s, five_seconds), city, type, sum(five_seconds_count) / 2 FROM (SELECT date_bin(5s, time) AS five_seconds, city, type, count(*) AS five_seconds_count FROM table1 WHERE (time >= 2024-09-24T06:15:30.000+00:00 AND time <= 2024-09-24T06:15:59.999+00:00) AND device_id IS NOT NULL GROUP BY 1, city, type, device_id HAVING avg(s1) > 1) GROUP BY 1, city, type order by 2,3,1
SELECT date_bin(10s, five_seconds), city, type, sum(five_seconds_count) / 2 FROM (SELECT date_bin(5s, time) AS five_seconds, city, type, count(1) AS five_seconds_count FROM table1 WHERE (time >= 2024-09-24T06:15:30.000+00:00 AND time <= 2024-09-24T06:15:59.999+00:00) AND device_id IS NOT NULL GROUP BY 1, city, type, device_id HAVING avg(s1) > 1) GROUP BY 1, city, type order by 2,3,1
SELECT device_id FROM table1 GROUP BY device_id order by device_id
select time from table1 group by time order by time
select mode(type), mode(s1),mode(s2),mode(s3),mode(s4),mode(s5),mode(s6),mode(s7),mode(s8),mode(s9),mode(s10) from table1 group by city
select approx_count_distinct(time), approx_count_distinct(province), approx_count_distinct(city), approx_count_distinct(region), approx_count_distinct(device_id), approx_count_distinct(color), approx_count_distinct(type), approx_count_distinct(s1), approx_count_distinct(s2), approx_count_distinct(s3), approx_count_distinct(s4), approx_count_distinct(s5), approx_count_distinct(s6), approx_count_distinct(s7), approx_count_distinct(s8), approx_count_distinct(s9), approx_count_distinct(s10) from table1
select approx_count_distinct(time, 0.02), approx_count_distinct(province, 0.02), approx_count_distinct(city, 0.02), approx_count_distinct(region, 0.02), approx_count_distinct(device_id, 0.02), approx_count_distinct(color, 0.02), approx_count_distinct(type, 0.02), approx_count_distinct(s1, 0.02), approx_count_distinct(s2, 0.02), approx_count_distinct(s3, 0.02), approx_count_distinct(s4, 0.02), approx_count_distinct(s5, 0.02), approx_count_distinct(s6, 0.02), approx_count_distinct(s7, 0.02), approx_count_distinct(s8, 0.02), approx_count_distinct(s9, 0.02), approx_count_distinct(s10, 0.02) from table1
select time,province,approx_count_distinct(s6),approx_count_distinct(s7) from table1 group by 1,2 order by 2,1
select time,province,approx_count_distinct(s6,0.02),approx_count_distinct(s7,0.02) from table1 group by 1,2 order by 2,1
select approx_count_distinct(time,0.0040625),approx_count_distinct(time,0.26) from table1
select approx_most_frequent(s2, 1, 10), approx_most_frequent(s3, 1, 10), approx_most_frequent(s4, 1, 10), approx_most_frequent(s5, 1, 10), approx_most_frequent(s8, 1, 10), approx_most_frequent(s9, 1, 10), approx_most_frequent(s10, 1, 10) from table1
SELECT time,province,approx_most_frequent(s2, 1, 10) from table1 group by 1,2 order by 2,1
select approx_percentile(time, 0.5),approx_percentile(s1,0.5),approx_percentile(s2,0.5),approx_percentile(s3,0.5),approx_percentile(s4,0.5) from table1
select time,province,approx_percentile(s1,0.5),approx_percentile(s2,0.5) from table1 group by 1,2 order by 2,1
select approx_percentile(s1,null,0.5) from table1
select 1 as g, approx_percentile(s1,null,0.5) from table1 group by 1
select percentile(time, 0.5),percentile(s1,0.5),percentile(s2,0.5),percentile(s3,0.5),percentile(s4,0.5),percentile(s9,0.5) from table1
select time,province,percentile(time, 0.5),percentile(s1,0.5),percentile(s2,0.5) from table1 group by 1,2 order by 2,1
select avg() from table1
select sum() from table1
select extreme() from table1
select first() from table1
select first_by() from table1
select last() from table1
select last_by() from table1
select approx_count_distinct() from table1
select approx_count_distinct(province, 0.3) from table1
select approx_count_distinct(province, 0.3) from table1
select approx_count_distinct(province, 'test') from table1
select approx_most_frequent(province, -10, 100) from table1
select approx_most_frequent(province, 'test', 100) from table1
select approx_most_frequent(province, 1.5, 100) from table1
select approx_most_frequent() from table1
select approx_percentile() from table1
select approx_percentile(s1,1.1) from table1
select approx_percentile(s1,'test') from table1
select approx_percentile(s5,0.5) from table1
select approx_percentile(s1,-1,0.5) from table1
select approx_percentile(s1,s2,0.5) from table1
select 1 as g, approx_percentile(s1,s2,0.5) from table1 group by 1
select percentile() from table1
select percentile(s1,1.1) from table1
select percentile(s1,'test') from table1
select percentile(s5,0.5) from table1
select distinct s1 from table1 order by s1
select distinct region, s1 from table1 order by region, s1
select distinct province,city,region,device_id from table1 order by province,city,region,device_id
select distinct s1 < 0 from table1 where s1 is not null
select distinct s1 from table1 group by s1 order by s1
select distinct s1 from table1 group by s1,s2 order by s1
select distinct avg(s1) from table1 group by s1 order by 1
select distinct avg(s1) from table1 group by s1,s2 order by 1
select distinct count(*) from table1 group by s1 order by 1
select distinct count(*) from table1 group by s1, s2 order by 1
select distinct s1 from table1 order by s2
select count(distinct province), count(distinct city), count(distinct region), count(distinct device_id), count(distinct s1), count(distinct s2), count(distinct s3), count(distinct s4), count(distinct s5), count(distinct s6), count(distinct s7), count(distinct s8), count(distinct s9), count(distinct s10) from table1
select province,city,region, count(distinct s1), count(distinct s2), count(distinct s3), count(distinct s4), count(distinct s5), count(distinct s6), count(distinct s7), count(distinct s8), count(distinct s9), count(distinct s10) from table1 group by 1,2,3 order by 1,2,3
select region, count(distinct s1), count(distinct s2), count(distinct s3), count(distinct s4), count(distinct s5), count(distinct s6), count(distinct s7), count(distinct s8), count(distinct s9), count(distinct s10) from table1 group by 1 order by 1
select count_if(distinct province = 'shanghai'), count_if(distinct city = 'shanghai'), count_if(distinct region= 'huangpu'), count_if(distinct device_id = 'd03'), count_if(distinct s1 < 0), count_if(distinct s2 is not null), count_if(distinct s3 is not null), count_if(distinct s4 is not null), count_if(distinct s5 is not null), count_if(distinct s6 is not null), count_if(distinct s7 is not null), count_if(distinct s8 is not null), count_if(distinct s9 is not null), count_if(distinct s10 is not null) from table1
select province,city,region, count_if(distinct s1 < 0), count_if(distinct s2 is not null), count_if(distinct s3 is not null), count_if(distinct s4 is not null), count_if(distinct s5 is not null), count_if(distinct s6 is not null), count_if(distinct s7 is not null), count_if(distinct s8 is not null), count_if(distinct s9 is not null), count_if(distinct s10 is not null) from table1 group by 1,2,3 order by 1,2,3
select region, count_if(distinct s1 < 0), count_if(distinct s2 is not null), count_if(distinct s3 is not null), count_if(distinct s4 is not null), count_if(distinct s5 is not null), count_if(distinct s6 is not null), count_if(distinct s7 is not null), count_if(distinct s8 is not null), count_if(distinct s9 is not null), count_if(distinct s10 is not null) from table1 group by 1 order by 1
select avg(distinct s1), avg(distinct s2), avg(distinct s3), avg(distinct s4) from table1
select province,city,region, avg(distinct s1), avg(distinct s2), avg(distinct s3), avg(distinct s4) from table1 group by 1,2,3 order by 1,2,3
select region, avg(distinct s1), avg(distinct s2), avg(distinct s3), avg(distinct s4) from table1 group by 1 order by 1
select sum(distinct s1), sum(distinct s2), sum(distinct s3), sum(distinct s4) from table1
select province,city,region, sum(distinct s1), sum(distinct s2), sum(distinct s3), sum(distinct s4) from table1 group by 1,2,3 order by 1,2,3
select region, sum(distinct s1), sum(distinct s2), sum(distinct s3), sum(distinct s4) from table1 group by 1 order by 1
select min(distinct province), min(distinct city), min(distinct region), min(distinct device_id), min(distinct s1), min(distinct s2), min(distinct s3), min(distinct s4), min(distinct s5), min(distinct s6), min(distinct s7), min(distinct s8), min(distinct s9), min(distinct s10) from table1
select province,city,region, min(distinct device_id), min(distinct s1), min(distinct s2), min(distinct s3), min(distinct s4), min(distinct s5), min(distinct s6), min(distinct s7), min(distinct s8), min(distinct s9), min(distinct s10) from table1 group by 1,2,3 order by 1,2,3
select region, min(distinct device_id), min(distinct s1), min(distinct s2), min(distinct s3), min(distinct s4), min(distinct s5), min(distinct s6), min(distinct s7), min(distinct s8), min(distinct s9), min(distinct s10) from table1 group by 1 order by 1
select min_by(distinct time, s1), min_by(distinct time, s2), min_by(distinct time, s3), min_by(distinct time, s4), min_by(distinct time, s5), min_by(distinct time, s6), min_by(distinct time, s9), min_by(distinct time, s10) from table1 where device_id='d11'
select device_id, min_by(distinct time, s1), min_by(distinct time, s2), min_by(distinct time, s3), min_by(distinct time, s4), min_by(distinct time, s5), min_by(distinct time, s6), min_by(distinct time, s9), min_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select max(distinct province), max(distinct city), max(distinct region), max(distinct device_id), max(distinct s1), max(distinct s2), max(distinct s3), max(distinct s4), max(distinct s5), max(distinct s6), max(distinct s7), max(distinct s8), max(distinct s9), max(distinct s10) from table1
select province,city,region,max(distinct device_id), max(distinct s1), max(distinct s2), max(distinct s3), max(distinct s4), max(distinct s5), max(distinct s6), max(distinct s7), max(distinct s8), max(distinct s9), max(distinct s10) from table1 group by 1,2,3 order by 1,2,3
select region,max(distinct device_id), max(distinct s1), max(distinct s2), max(distinct s3), max(distinct s4), max(distinct s5), max(distinct s6), max(distinct s7), max(distinct s8), max(distinct s9), max(distinct s10) from table1 group by 1 order by 1
select max_by(distinct time, s1), max_by(distinct time, s2), max_by(distinct time, s3), max_by(distinct time, s4), max_by(distinct time, s5), max_by(distinct time, s6), max_by(distinct time, s9), max_by(distinct time, s10) from table1 where device_id='d11'
select device_id, max_by(distinct time, s1), max_by(distinct time, s2), max_by(distinct time, s3), max_by(distinct time, s4), max_by(distinct time, s5), max_by(distinct time, s6), max_by(distinct time, s9), max_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select first(distinct s1), first(distinct s2), first(distinct s3), first(distinct s4), first(distinct s5), first(distinct s6), first(distinct s7), first(distinct s8), first(distinct s9), first(distinct s10) from table1 where device_id='d11'
select province,city,region, first(distinct s1), first(distinct s2), first(distinct s3), first(distinct s4), first(distinct s5), first(distinct s6), first(distinct s7), first(distinct s8), first(distinct s9), first(distinct s10) from table1 where device_id='d11' or device_id='d03' group by 1,2,3 order by 1,2,3
select region, first(distinct s1), first(distinct s2), first(distinct s3), first(distinct s4), first(distinct s5), first(distinct s6), first(distinct s7), first(distinct s8), first(distinct s9), first(distinct s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select first_by(distinct time, s1), first_by(distinct time, s2), first_by(distinct time, s3), first_by(distinct time, s4), first_by(distinct time, s5), first_by(distinct time, s6), first_by(distinct time, s7), first_by(distinct time, s8), first_by(distinct time, s9), first_by(distinct time, s10) from table1 where device_id='d11'
select province,city,region, first_by(distinct time, s1), first_by(distinct time, s2), first_by(distinct time, s3), first_by(distinct time, s4), first_by(distinct time, s5), first_by(distinct time, s6), first_by(distinct time, s7), first_by(distinct time, s8), first_by(distinct time, s9), first_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1,2,3 order by 1,2,3
select region, first_by(distinct time, s1), first_by(distinct time, s2), first_by(distinct time, s3), first_by(distinct time, s4), first_by(distinct time, s5), first_by(distinct time, s6), first_by(distinct time, s7), first_by(distinct time, s8), first_by(distinct time, s9), first_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select last(distinct s1), last(distinct s2), last(distinct s3), last(distinct s4), last(distinct s5), last(distinct s6), last(distinct s7), last(distinct s8), last(distinct s9), last(distinct s10) from table1 where device_id='d11'
select province,city,region, last(distinct s1), last(distinct s2), last(distinct s3), last(distinct s4), last(distinct s5), last(distinct s6), last(distinct s7), last(distinct s8), last(distinct s9), last(distinct s10) from table1 where device_id='d11' or device_id='d03' group by 1,2,3 order by 1,2,3
select region, last(distinct s1), last(distinct s2), last(distinct s3), last(distinct s4), last(distinct s5), last(distinct s6), last(distinct s7), last(distinct s8), last(distinct s9), last(distinct s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select last_by(distinct time, s1), last_by(distinct time, s2), last_by(distinct time, s3), last_by(distinct time, s4), last_by(distinct time, s5), last_by(distinct time, s6), last_by(distinct time, s7), last_by(distinct time, s8), last_by(distinct time, s9), last_by(distinct time, s10) from table1 where device_id='d11'
select province,city,region, last_by(distinct time, s1), last_by(distinct time, s2), last_by(distinct time, s3), last_by(distinct time, s4), last_by(distinct time, s5), last_by(distinct time, s6), last_by(distinct time, s7), last_by(distinct time, s8), last_by(distinct time, s9), first_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1,2,3 order by 1,2,3
select region, last_by(distinct time, s1), last_by(distinct time, s2), last_by(distinct time, s3), last_by(distinct time, s4), last_by(distinct time, s5), last_by(distinct time, s6), last_by(distinct time, s7), last_by(distinct time, s8), last_by(distinct time, s9), first_by(distinct time, s10) from table1 where device_id='d11' or device_id='d03' group by 1 order by 1
select extreme(distinct s1), extreme(distinct s2), extreme(distinct s3), extreme(distinct s4) from table1
select province,city,region, extreme(distinct s1), extreme(distinct s2), extreme(distinct s3), extreme(distinct s4) from table1 group by 1,2,3 order by 1,2,3
select region, extreme(distinct s1), extreme(distinct s2), extreme(distinct s3), extreme(distinct s4) from table1 group by 1 order by 1
select round(VAR_POP(distinct s1),1), round(VAR_POP(distinct s2),1), round(VAR_POP(distinct s3),1), round(VAR_POP(distinct s4),1) from table1
select province,city,region, round(VAR_POP(distinct s1),1), round(VAR_POP(distinct s2),1), round(VAR_POP(distinct s3),1), round(VAR_POP(distinct s4),1) from table1 group by 1,2,3 order by 1,2,3
select region, round(VAR_POP(distinct s1),1), round(VAR_POP(distinct s2),1), round(VAR_POP(distinct s3),1), round(VAR_POP(distinct s4),1) from table1 group by 1 order by 1
select count(s1), count(distinct s1) from table1
select province,city,region,device_id,count(s1), count(distinct s1) from table1 group by 1,2,3,4 order by 1,2,3,4
select count(distinct s1), avg(distinct s1) from table1
select count(distinct device_id) from table1 group by date_bin(1d,time) order by 1
select province,city,region,count(distinct s1), avg(distinct s1) from table1 group by 1,2,3 order by 1,2,3
select date_bin(5s, time) as hour_time, count(*) from table1 where device_id = 'd01' group by hour_time order by hour_time
select device_id as province, province as input_province from table1 where device_id in ('d01', 'd09') order by province limit 2
select distinct s1 as x from table1 where device_id = 'd01' and s1 is not null order by x
select s1 as x from table1 where device_id = 'd01' and s1 is not null order by x + 1
select row_number() over (order by time) as rn from table1 where device_id = 'd01' order by rn
select s1 as x, count(*) from table1 where device_id = 'd01' and s1 is not null group by rollup(x) order by x nulls last
select s1 as x, count(*) from table1 where device_id = 'd01' and s1 is not null group by cube(x) order by x nulls last
select s1 as x, count(*) from table1 where device_id = 'd01' and s1 is not null group by grouping sets ((x)) order by x
select s1 as x, s2 as x, count(*) from table1 group by rollup(x)
select count(distinct *) from table1
select distinct (s1,s2) from table1
select (s1,s2) from table1
select * from table1 where (s1,s2) is not null
select count(1) from (select * from table1 where s1 + 1 < 1) group by device_id,s1
select count(1) from (select * from table1 where s1 + 1 < 1) group by device_id
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), skewness(s2), kurtosis(s1), kurtosis(s2), corr(s3, s4), covar_pop(s3, s4), covar_samp(s3, s4), regr_slope(s3, s4), regr_intercept(s3, s4), skewness(s3), skewness(s4), kurtosis(s3), kurtosis(s4) from stat_table where device_id = 'd1'
select corr(s1, s7), covar_pop(s1, s7), covar_samp(s1, s7), regr_slope(s1, s7), regr_intercept(s1, s7), skewness(s7), kurtosis(s7) from stat_table where device_id = 'd1'
select count(*) from table1 where time >= 0 and time < -1
select province, city, region, device_id, date_bin(1h, time), count(s1) from table1 where s1 >= 40 group by 1,2,3,4,5 order by province, city, region, device_id, date_bin(1h, time) limit 1
SELECT scenario,date_bin(5ms,time) AS window_start,rate(value_double,time,window_start,window_start + 5) AS rate_value,increase(value_double,time,window_start,window_start + 5) AS increase_value,irate(value_double,time) AS irate_value,delta(value_double,time,window_start,window_start + 5) AS delta_value FROM (SELECT time,scenario,value_double FROM rate_test WHERE scenario='timestamp_normal') GROUP BY scenario,window_start
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='reset'
SELECT scenario,rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario IN ('timestamp_normal','reset') GROUP BY scenario ORDER BY scenario
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(gauge,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='distributed'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(gauge,sample_time,window_start,window_end) AS delta_value FROM rate_merge_test
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='unordered'
SELECT window_start,window_end,rate(value_double,time,window_start,window_end) AS rate_value,increase(value_double,time,window_start,window_end) AS increase_value,irate(value_double,time) AS irate_value,delta(value_double,time,window_start,window_end) AS delta_value FROM TUMBLE(DATA => (SELECT time,value_double FROM rate_test WHERE scenario='timestamp_normal'),TIMECOL => 'time',SIZE => 5ms) GROUP BY window_start,window_end
SELECT window_start,window_end,rate(value_double,time,window_start,window_end) AS rate_value,increase(value_double,time,window_start,window_end) AS increase_value,irate(value_double,time) AS irate_value,delta(value_double,time,window_start,window_end) AS delta_value FROM HOP(DATA => (SELECT time,value_double FROM rate_test WHERE scenario='timestamp_normal' AND time < 4),TIMECOL => 'time',SLIDE => 2ms,SIZE => 4ms) GROUP BY window_start,window_end ORDER BY window_start
USE test
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='single'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='missing'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='two_reset'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='nulls'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='multiple_reset'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='zero'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value FROM rate_test WHERE scenario='zero_protection'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='threshold'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='far_boundary'
SELECT rate(value_double,sample_time,window_start,window_end) AS rate_value,increase(value_double,sample_time,window_start,window_end) AS increase_value,irate(value_double,sample_time) AS irate_value,delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='boundary' AND sample_time >= window_start AND sample_time < window_end
SELECT date_bin_gapfill(1s,time) AS gap_start,rate(value_double,time,gap_start,gap_start + 1000) AS rate_value,increase(value_double,time,gap_start,gap_start + 1000) AS increase_value,irate(value_double,time) AS irate_value,delta(value_double,time,gap_start,gap_start + 1000) AS delta_value FROM rate_test WHERE scenario='gapfill' AND time >= 11000 AND time < 14000 GROUP BY gap_start ORDER BY gap_start
SELECT rate(value_i32,sample_time,window_start,window_end) AS rate_i32,rate(value_i64,sample_time,window_start,window_end) AS rate_i64,rate(value_float,sample_time,window_start,window_end) AS rate_float,rate(value_double,sample_time,window_start,window_end) AS rate_double,increase(value_i32,sample_time,window_start,window_end) AS increase_i32,increase(value_i64,sample_time,window_start,window_end) AS increase_i64,increase(value_float,sample_time,window_start,window_end) AS increase_float,increase(value_double,sample_time,window_start,window_end) AS increase_double,irate(value_i32,sample_time) AS irate_i32,irate(value_i64,sample_time) AS irate_i64,irate(value_float,sample_time) AS irate_float,irate(value_double,sample_time) AS irate_double,delta(value_i32,sample_time,window_start,window_end) AS delta_i32,delta(value_i64,sample_time,window_start,window_end) AS delta_i64,delta(value_float,sample_time,window_start,window_end) AS delta_float,delta(value_double,sample_time,window_start,window_end) AS delta_double FROM rate_test WHERE scenario='timestamp_normal'
SELECT rate(value_double,time,CAST('1970-01-01T00:00:00.000+00:00' AS TIMESTAMP),CAST('1970-01-01T00:00:00.005+00:00' AS TIMESTAMP)) AS rate_value,irate(value_double,time) AS irate_value FROM rate_test WHERE scenario='timestamp_normal'
SELECT delta(value_double,sample_time,window_start,window_end) AS delta_value FROM rate_test WHERE scenario='negative_delta'
SELECT delta(value_col,sample_time,window_start,window_end) AS delta_value FROM rate_int32_extreme
SELECT delta(value_col,sample_time,window_start,window_end) AS delta_value FROM rate_int64_extreme
SELECT irate(value_double,sample_time,window_start) FROM rate_test
SELECT irate(text_value,sample_time) FROM rate_test
SELECT irate(value_double,bool_value) FROM rate_test
SELECT increase(value_double,sample_time,text_value,window_end) FROM rate_test
SELECT delta(value_double,sample_time,window_start,bool_value) FROM rate_test
SELECT rate(from_ieee754_64(X'7FF8000000000000'),sample_time,window_start,window_end) FROM rate_test WHERE scenario='timestamp_normal'
SELECT increase(from_ieee754_64(X'7FF0000000000000'),sample_time,window_start,window_end) FROM rate_test WHERE scenario='timestamp_normal'
SELECT irate(from_ieee754_64(X'FFF0000000000000'),sample_time) FROM rate_test WHERE scenario='timestamp_normal'
SELECT delta(from_ieee754_64(X'7FF8000000000000'),sample_time,window_start,window_end) FROM rate_test WHERE scenario='timestamp_normal'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='negative_delta'
SELECT increase(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='negative_delta'
SELECT irate(value_double,sample_time) FROM rate_test WHERE scenario='negative_delta'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='null_time'
SELECT irate(value_double,sample_time) FROM rate_test WHERE scenario='null_time'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='null_start'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='null_end'
SELECT increase(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='null_start'
SELECT delta(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='null_end'
SELECT rate(value_double,sample_time,CAST(5000 AS INT64),CAST(0 AS INT64)) FROM rate_test WHERE scenario='timestamp_normal'
SELECT rate(value_double,sample_time,CAST(0 AS INT64),CAST(0 AS INT64)) FROM rate_test WHERE scenario='timestamp_normal'
SELECT increase(value_double,sample_time,CAST(5000 AS INT64),CAST(0 AS INT64)) FROM rate_test WHERE scenario='timestamp_normal'
SELECT delta(value_double,sample_time,CAST(0 AS INT64),CAST(0 AS INT64)) FROM rate_test WHERE scenario='timestamp_normal'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario='outside_before'
SELECT irate(value_double,sample_time) FROM rate_test WHERE scenario='duplicate_time'
SELECT rate(value_double,sample_time,window_start,window_end) FROM rate_test WHERE scenario IN ('counter_a','counter_b')
SELECT scenario,rate(value_double,sample_time,window_start,window_end) AS rate_value FROM rate_test WHERE scenario IN ('counter_a','counter_b') GROUP BY scenario ORDER BY scenario
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), skewness(s2), kurtosis(s1) from stat_table where device_id = 'd1' and time <= 3
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), kurtosis(s1) from stat_table where device_id = 'd4'
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), kurtosis(s1) from stat_table where device_id = 'd3'
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), kurtosis(s1) from stat_table where device_id = 'n1'
select corr(s1, s2), covar_pop(s1, s2), covar_samp(s1, s2), regr_slope(s1, s2), regr_intercept(s1, s2), skewness(s1), kurtosis(s1) from stat_table where device_id = 'd2'
select device_id, corr(s1, s2), covar_samp(s1, s2), skewness(s1), kurtosis(s1) from stat_table where device_id in ('d1', 'd2') group by device_id having corr(s1, s2) < 0 and covar_samp(s1, s2) < 0 order by device_id
select device_id, time, corr(s1, s2) over (partition by device_id order by time rows between 1 preceding and 1 following) as corr_v, covar_pop(s1, s2) over (partition by device_id order by time rows between 1 preceding and 1 following) as covar_pop_v, covar_samp(s1, s2) over (partition by device_id order by time rows between 1 preceding and 1 following) as covar_samp_v, regr_slope(s1, s2) over (partition by device_id order by time rows between 1 preceding and 1 following) as slope_v, regr_intercept(s1, s2) over (partition by device_id order by time rows between 1 preceding and 1 following) as intercept_v from stat_table where device_id = 'd1' order by device_id, time
select device_id, time, skewness(s1) over (partition by device_id order by time rows between 3 preceding and current row) as skew_v, kurtosis(s1) over (partition by device_id order by time rows between 3 preceding and current row) as kurt_v from stat_table where device_id = 'd1' order by device_id, time
select corr(s5, s1) from stat_table where device_id = 'd1'
select covar_pop(s1, s6) from stat_table where device_id = 'd1'
select covar_samp(s6, s1) from stat_table where device_id = 'd1'
select regr_slope(s6, s1) from stat_table where device_id = 'd1'
select regr_intercept(s5, s1) from stat_table where device_id = 'd1'
select skewness(s5) from stat_table where device_id = 'd1'
select kurtosis(s6) from stat_table where device_id = 'd1'
select corr(s1) from stat_table where device_id = 'd1'
select covar_pop(s1) from stat_table where device_id = 'd1'
select covar_samp(s1) from stat_table where device_id = 'd1'
select regr_slope(s1) from stat_table where device_id = 'd1'
select regr_intercept(s1) from stat_table where device_id = 'd1'
select skewness(s1, s2) from stat_table where device_id = 'd1'
select kurtosis(s1, s2) from stat_table where device_id = 'd1'
