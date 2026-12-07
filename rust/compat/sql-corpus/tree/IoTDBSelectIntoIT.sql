CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
INSERT INTO root.sg.d1(time, s1) VALUES (1, 1)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (2, 2, 2)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (3, 3, 3)
INSERT INTO root.sg.d1(time, s2) VALUES (4, 4)
INSERT INTO root.sg.d1(time, s1) VALUES (5, 5)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (6, 6, 6)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (7, 7, 7)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (8, 8, 8)
INSERT INTO root.sg.d1(time, s2) VALUES (9, 9)
INSERT INTO root.sg.d1(time, s1) VALUES (10, 10)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (11, 11, 11)
INSERT INTO root.sg.d1(time, s1, s2) VALUES (12, 12, 12)
INSERT INTO root.sg.d2(time, s1, s2) VALUES (1, 1, 1)
INSERT INTO root.sg.d2(time, s2) VALUES (2, 2)
INSERT INTO root.sg.d2(time, s1) VALUES (3, 3)
INSERT INTO root.sg.d2(time, s1, s2) VALUES (4, 4, 4)
INSERT INTO root.sg.d2(time, s2) VALUES (5, 5)
INSERT INTO root.sg.d2(time, s2) VALUES (6, 6)
INSERT INTO root.sg.d2(time, s1) VALUES (7, 7)
INSERT INTO root.sg.d2(time, s1, s2) VALUES (8, 8, 8)
INSERT INTO root.sg.d2(time, s1, s2) VALUES (10, 10, 10)
INSERT INTO root.sg.d2(time, s2) VALUES (11, 11)
INSERT INTO root.sg.d2(time, s1) VALUES (12, 12)
flush
CREATE DATABASE root.sg1
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.sg1.d1.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
create timeseries root.db.d1.s1 BOOLEAN encoding=PLAIN
create timeseries root.db.d1.s2 FLOAT encoding=RLE
create timeseries root.db.d1.s3 TEXT encoding=PLAIN
create timeseries root.db.d1.s4 INT32 encoding=PLAIN
create timeseries root.db.d1.s5 INT64 encoding=PLAIN
create timeseries root.db.d1.s6 DOUBLE encoding=PLAIN
create timeseries root.db.d1.s7 timestamp encoding=PLAIN
create timeseries root.db.d1.s8 string encoding=PLAIN
create timeseries root.db.d1.s9 blob encoding=PLAIN
create timeseries root.db.d1.s10 date encoding=PLAIN
CREATE ALIGNED TIMESERIES root.db.d2(s1 BOOLEAN encoding=PLAIN, s2 FLOAT encoding=RLE,s3 TEXT encoding=PLAIN,s4 INT32 encoding=PLAIN,s5 INT64 encoding=PLAIN,s6 DOUBLE encoding=PLAIN,s7 timestamp,s8 string,s9 blob,s10 date)
insert into root.db.d1(time,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1,true,1.1,'hello1',1,1,1.9,1997-01-01T08:00:00.001+08:00,'Hong Kong',X'486f6e67204b6f6e6720426c6f6221','1997-07-01')
insert into root.db.d1(time,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(3,false,1.3,'hello3',3,3,2.1,1997-01-03T08:00:00.001+08:00,'Hong Kong-3',X'486f6e67204b6f6e6720426c6f6224','1997-07-03')
insert into root.db.d1(time,s2) values(2,1.2)
CREATE DATABASE root.sg_type
select s1, s2 into root.sg_bk1.new_d(t1, t2, t3, t4) from root.sg.*
select t1, t3, t2, t4 from root.sg_bk1.new_d
select s1, s2 into root.sg_bk2.new_${2}(::) from root.sg.*
select new_d1.s1, new_d1.s2, new_d2.s1, new_d2.s2 from root.sg_bk2
select s1, s2, s1, s2 into root.sg_bk3.new_d1(t1, t2), aligned root.sg_bk3.new_d2(t1, t2) from root.sg.d1
select new_d1.t1, new_d1.t2, new_d2.t1, new_d2.t2 from root.sg_bk3
select s1, s2 into root.sg_bk4.new_${2}(::) from root.sg1.d1, root.sg1.d2
select count(d1.s1), last_value(d1.s2), count(d2.s1), last_value(d2.s2) into root.sg_agg1.d1(count_s1, last_value_s2), aligned root.sg_agg1.d2(count_s1, last_value_s2) from root.sg
select count_s1, last_value_s2 from root.sg_agg1.d1, root.sg_agg1.d2
select count_s1, last_value_s2 from root.sg_agg2.d1, root.sg_agg2.d2
select d1.s1 + d2.s1, -sin(d1.s2), top_k(d2.s2,'k'='3') into root.sg_expr.d(k1, k2, k3) from root.sg
select k1, k2, k3 from root.sg_expr.d
CREATE ALIGNED TIMESERIES root.sg_bk1.new_aligned_d(t1 INT32, t2 INT32, t3 FLOAT, t4 FLOAT)
select s1, s2 into aligned root.sg_bk1.new_aligned_d(t1, t2, t3, t4) from root.sg.*
select t1, t3, t2, t4 from root.sg_bk1.new_aligned_d
select s1, s2 into root.sg_bk1.new_aligned_d(t1, t2, t3, t4) from root.sg.*
select t1, t3, t2, t4 from root.sg_bk1.new_aligned_d
select s1, s2 into root.sg_abd_bk1.new_d(t1, t2), root.sg_abd_bk1.new_d(t3, t4) from root.sg.* align by device
select t1, t2, t3, t4 from root.sg_abd_bk1.new_d
select s1, s2 into root.sg_abd_bk2.new_${2}(::) from root.sg.* align by device
select new_d1.s1, new_d1.s2, new_d2.s1, new_d2.s2 from root.sg_abd_bk2
select s1, s2, s1, s2 into root.sg_abd_bk3.new_d1(t1, t2, t3, t4) from root.sg.d1 align by device
select t1, t2, t3, t4 from root.sg_abd_bk3.new_d1
select s1, s2 into root.sg_abd_bk4.new_${2}(::) from root.sg1.d1, root.sg1.d2 align by device
select count(s1), last_value(s2) into root.sg_abd_agg1.${2}(count_s1, last_value_s2) from root.sg.* align by device
select count_s1, last_value_s2 from root.sg_abd_agg1.d1, root.sg_abd_agg1.d2
select count_s1, last_value_s2 from root.sg_abd_agg2.d1, root.sg_abd_agg2.d2
select s1 + s2, -sin(s1), top_k(s2,'k'='3') into root.sg_abd_expr.::(k1, k2, k3) from root.sg.* align by device
select k1, k2, k3 from root.sg_abd_expr.*
select avg(s1), sum(s1) + sum(s1), count(s2) into root.agg_expr.${2}(avg_s1, sum_s1_add_s1, count_s2) from root.sg.d1, root.sg.d2 align by device
select avg_s1, sum_s1_add_s1, count_s2 from root.agg_expr.*
select s1 as k1 into root.sg_abd_alias.d1(::) from root.sg.d1 align by device
select s1 as k1 into root.sg_abd_alias.d2(::) from root.sg.d1
CREATE USER tempuser1 'temppw1123456'
GRANT WRITE_DATA on root.sg_bk.** TO USER tempuser1
select s1, s2 into root.sg_bk.new_d(t1, t2, t3, t4) from root.sg.*
select * from root.sg_bk.new_d
CREATE USER tempuser2 'temppw2123456'
GRANT WRITE_DATA on root.sg.** TO USER tempuser2
select s1, s2 into root.sg_bk.new_d(t1, t2, t3, t4) from root.sg.*
select s_int32 into root.sg_type.d_1(s_boolean) from root.sg_type.d_0
select s_int64 into root.sg_type.d_1(s_int32) from root.sg_type.d_0
select s_int64 into root.sg_type.d_1(s_float) from root.sg_type.d_0
select s_int64 into root.sg_type.d_1(s_boolean) from root.sg_type.d_0
select s_float into root.sg_type.d_1(s_int32) from root.sg_type.d_0
select s_float into root.sg_type.d_1(s_int64) from root.sg_type.d_0
select s_float into root.sg_type.d_1(s_boolean) from root.sg_type.d_0
select s_double into root.sg_type.d_1(s_int32) from root.sg_type.d_0
select s_double into root.sg_type.d_1(s_int64) from root.sg_type.d_0
select s_double into root.sg_type.d_1(s_float) from root.sg_type.d_0
select s_double into root.sg_type.d_1(s_boolean) from root.sg_type.d_0
select s_boolean into root.sg_type.d_1(s_int32) from root.sg_type.d_0
select s_boolean into root.sg_type.d_1(s_int64) from root.sg_type.d_0
select s_boolean into root.sg_type.d_1(s_float) from root.sg_type.d_0
select s_boolean into root.sg_type.d_1(s_double) from root.sg_type.d_0
select s_text into root.sg_type.d_1(s_int32) from root.sg_type.d_0
select s_text into root.sg_type.d_1(s_int64) from root.sg_type.d_0
select s_text into root.sg_type.d_1(s_float) from root.sg_type.d_0
select s_text into root.sg_type.d_1(s_double) from root.sg_type.d_0
select s_text into root.sg_type.d_1(s_boolean) from root.sg_type.d_0
select s_int32, s_int32, s_int32, s_int64, s_float into root.sg_type.d_1(s_int64, s_float, s_double), root.sg_type.d_2(s_double), root.sg_type.d_3(s_double) from root.sg_type.d_0
select d_1.s_int64, d_1.s_float, d_1.s_double, d_2.s_double, d_3.s_double from root.sg_type
select s7 into root.db.d2(s7) from root.db.d1
select s8 into root.db.d2(s8) from root.db.d1
select s9 into root.db.d2(s9) from root.db.d1
select s10 into root.db.d2(s10) from root.db.d1
select s7,s8,s9,s10 from root.db.d2
select count(d1.s1), last_value(d1.s2), count(d2.s1), last_value(d2.s2) into root.sg_agg1.`d1`(`count_s1`, last_value_s2), aligned root.sg_agg1.d2(count_s1, last_value_s2) from root.sg
select count_s1, last_value_s2 from root.sg_agg1.d1, root.sg_agg1.d2
select count(s1), last_value(s2) into root.sg_abd_agg1.`d1`(`count_s1`, last_value_s2) from root.sg.d1 align by device
select count_s1, last_value_s2 from root.sg_abd_agg1.d1, root.sg_abd_agg1.d2
