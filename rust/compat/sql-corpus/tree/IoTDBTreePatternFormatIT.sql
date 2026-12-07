insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (1, 1)
insert into root.db2.d1(time, s) values (1, 1)
select * from root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (1, 1)
insert into root.db2.d1(time, s) values (1, 1)
select * from root.db2.**,root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (1, 1)
insert into root.db2.d1(time, s) values (1, 1)
select * from root.db2.**,root.db.**
insert into root.db.d1(time, s, s1) values (1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db2.d1(time, s, t) values (3, 3, 3)
insert into root.db3.d1(time, s) values (4, 4)
select * from root.db2.**,root.db.**
insert into root.db.d1(time, s, s1) values (1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db2.d1(time, s, t) values (3, 3, 3)
insert into root.db3.d1(time, s) values (4, 4)
select * from root.db2.**,root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db.d3(time, s) values (3, 3)
insert into root.db1.d1(time, s) values (4, 4)
select * from root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db.d3(time, s) values (3, 3)
insert into root.db1.d1(time, s) values (4, 4)
select * from root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db.d3(time, s) values (3, 3)
insert into root.db1.d1(time, s) values (4, 4)
select * from root.db1.**,root.db.**
insert into root.db.d1(time, s, s1, t) values (1, 1, 1, 1)
insert into root.db.d2(time, s) values (2, 2)
insert into root.db.d3(time, s) values (3, 3)
insert into root.db1.d1(time, s) values (4, 4)
select * from root.db1.**,root.db.**
insert into root.test.g_0.d_21(time, s_1) values (1, 1)
insert into root.test.g_0.d_22(time, s_1) values (2, 2)
insert into root.test.g_0.d_20(time, s_0, s_1) values (3, 3, 3)
insert into root.test.g_0.d_30(time, s_1) values (4, 4)
select * from root.test.**
insert into root.test.g_0.d_21(time, s_1) values (1, 1)
insert into root.test.g_0.d_22(time, s_1) values (2, 2)
insert into root.test.g_0.d_20(time, s_0, s_1) values (3, 3, 3)
insert into root.test.g_0.d_30(time, s_1) values (4, 4)
select * from root.test.**
