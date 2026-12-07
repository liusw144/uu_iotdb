CREATE DATABASE root.db
CREATE DATABASE root.db1
CREATE TIMESERIES root.db.d1.s1 WITH DATATYPE=INT32, ENCODING=PLAIN tags(city=Beijing)
CREATE TIMESERIES root.db.d1.s2 WITH DATATYPE=INT64, ENCODING=PLAIN tags(city=Nanjing)
CREATE TIMESERIES root.db.d1.s3 WITH DATATYPE=DOUBLE, ENCODING=PLAIN tags(city=Nanjing)
CREATE TIMESERIES root.db.d1.s4 WITH DATATYPE=FLOAT, ENCODING=PLAIN tags(city=Nanjing)
CREATE TIMESERIES root.db.d1.s5 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN tags(city=Nanjing)
CREATE TIMESERIES root.db.d1.s6 WITH DATATYPE=TEXT, ENCODING=PLAIN tags(city=Nanjing)
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(1, 2, 3, 0.11234, 101.143445345,true,null)
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(2, 2, 4, 10.11234, 20.1443465345,true,'sss')
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(3, 2, 555, 120.161234, 20.61437245345,true,'sss')
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(4, 2, 12341234, 101.131234, null,true,'sss')
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(5, 2, 55678, 90.116234, 20.8143454345,true,'sss')
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(6, 2, 12355, null, 60.71443345345,true,'sss')
INSERT INTO root.db.d1(timestamp,s1,s2,s3,s4,s5,s6) values(1678695379764, 2, 12345, 120.511234, 10.143425345,null,'sss')
flush
select round(s1) from root.**
select round(s2) from root.**
select round(s3) from root.**
select round(s4) from root.**
select round(s1,1) from root.**
select round(s2,1) from root.**
select round(s3,1) from root.**
select round(s3,2) from root.**
select round(s3,3) from root.**
select round(s3,4) from root.**
select round(s4,5) from root.**
select round(s4,1) from root.**
select round(s1,-1) from root.**
select round(s2,-1) from root.**
select round(s3,-1) from root.**
select round(s4,-1) from root.**
select change_points(s2),ROUND(s2,1) from root.**
select change_points(s2),ROUND(s3,1) from root.**
select change_points(s2),ROUND(s3,2) from root.**
select change_points(s2),ROUND(s3,3) from root.**
select change_points(s2),ROUND(s3,4) from root.**
select change_points(s2),ROUND(s4,5) from root.**
select round(s5) from root.**
select round(s6) from root.**
