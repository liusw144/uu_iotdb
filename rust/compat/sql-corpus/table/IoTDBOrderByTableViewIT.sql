CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.num WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.sg.d1.bignum WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.sg.d1.floatnum WITH DATATYPE=DOUBLE, ENCODING=RLE, 'MAX_POINT_NUMBER'='5'
CREATE TIMESERIES root.sg.d1.str WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d1.bool WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(0,3,2947483648,231.2121,"coconut",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(20,2,2147483648,434.12,"pineapple",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(40,1,2247483648,12.123,"apricot",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(80,9,2147483646,43.12,"apple",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(100,8,2147483964,4654.231,"papaya",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536000000,6,2147483650,1231.21,"banana",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536000100,10,3147483648,231.55,"pumelo",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536000500,4,2147493648,213.1,"peach",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536001000,5,2149783648,56.32,"orange",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536010000,7,2147983648,213.112,"lemon",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(31536100000,11,2147468648,54.121,"pitaya",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(41536000000,12,2146483648,45.231,"strawberry",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(41536000020,14,2907483648,231.34,"cherry",FALSE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(41536900000,13,2107483648,54.12,"lychee",TRUE)
insert into root.sg.d1(timestamp,num,bignum,floatnum,str,bool) values(51536000000,15,3147483648,235.213,"watermelon",TRUE)
CREATE DATABASE db
USE db
CREATE VIEW table0 (device string tag, num int32 field, bignum int64 field, floatnum double field, str TEXT field, bool BOOLEAN field) as root.sg.**
CREATE TIMESERIES root.sg.d2.num WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.bignum WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.sg.d2.floatnum WITH DATATYPE=DOUBLE, ENCODING=RLE, 'MAX_POINT_NUMBER'='5'
CREATE TIMESERIES root.sg.d2.str WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.sg.d2.bool WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(0,3,2947483648,231.2121,"coconut",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(20,2,2147483648,434.12,"pineapple",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(40,1,2247483648,12.123,"apricot",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(80,9,2147483646,43.12,"apple",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(100,8,2147483964,4654.231,"papaya",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536000000,6,2147483650,1231.21,"banana",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536000100,10,3147483648,231.55,"pumelo",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536000500,4,2147493648,213.1,"peach",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536001000,5,2149783648,56.32,"orange",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536010000,7,2147983648,213.112,"lemon",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(31536100000,11,2147468648,54.121,"pitaya",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(41536000000,12,2146483648,45.231,"strawberry",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(41536000020,14,2907483648,231.34,"cherry",FALSE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(41536900000,13,2107483648,54.12,"lychee",TRUE)
insert into root.sg.d2(timestamp,num,bignum,floatnum,str,bool) values(51536000000,15,3147483648,235.213,"watermelon",TRUE)
select Time,num,bigNum,floatNum,str,bool from table0 as t where t.device='d1' order by t.num
select Time,num,bigNum,floatNum,str,bool from table0 t where t.device='d1' order by bigNum,t.time
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by floatNum
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by str
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by num desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by bigNum desc, time asc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by floatNum desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by str desc
select Time,num+bigNum,floatNum from table0 where device='d1' order by str
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by bool asc, str asc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by bool asc, num desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by bigNum desc, floatNum desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by str desc, floatNum desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by num+floatNum desc, floatNum desc
select Time,num+bigNum from table0 where device='d1' order by num+floatNum desc, floatNum desc
select Time,num+floatNum from table0 where device='d1' order by floatNum+num desc, floatNum desc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by str desc, str asc
select Time,num,bigNum,floatNum,str,bool from table0 where device='d1' order by str, str
select Time,num from table0 where device='d1' order by num limit 5
select avg(num) from root.sg.d group by session(10000ms) order by avg(num) desc
select avg(num) from root.sg.d group by session(10000ms) order by max_value(floatNum)
select avg(num) from root.sg.d group by session(10000ms) order by avg(num) desc,max_value(floatNum)
select avg(num)+avg(floatNum) from root.sg.d group by session(10000ms) order by avg(num)+avg(floatNum)
select min_value(bigNum) from root.sg.d group by session(10000ms) order by avg(num)+avg(floatNum)
select min_value(num)+min_value(bigNum) from root.sg.d group by session(10000ms) order by avg(num)+avg(floatNum)
select avg(num)+min_value(floatNum) from root.sg.d group by session(10000ms) order by max_value(floatNum)
select avg(num)+avg(floatNum) from root.sg.d group by session(10000ms) order by avg(floatNum)+avg(num)
select Time,device,num+bigNum from table0 order by num+floatNum desc, floatNum desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by num, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by floatNum, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by str, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by num desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by str desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by bool asc, num desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by bigNum desc, floatNum desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by str desc, floatNum desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by bigNum desc, device desc, time asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by bigNum desc, time desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by time desc, bigNum desc, device asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by device desc, bigNum desc, time asc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by device desc, time asc, bigNum desc
select Time,device,num,bigNum,floatNum,str,bool from table0 order by bigNum desc, device desc, num asc, time asc
select avg(num) from root.** group by session(10000ms) order by avg(num) align by device
select avg(num) from root.** order by avg(num) align by device
select avg(num)+avg(bigNum) from root.** order by max_value(floatNum) align by device
select avg(num)+avg(bigNum) from root.** order by max_value(floatNum)+min_value(num) align by device
select avg(num) from root.** order by max_value(floatNum)+avg(num) align by device
select avg(num) from root.** order by max_value(floatNum)+avg(num), device asc, time desc align by device
select avg(num) from root.** order by max_value(floatNum)+avg(num), time asc, device desc align by device
select avg(num) from root.** order by time asc, max_value(floatNum)+avg(num), device desc align by device
select avg(num) from root.** order by device asc, max_value(floatNum)+avg(num), time desc align by device
select avg(num) from root.** order by max_value(floatNum) desc,time asc, avg(num) asc, device desc align by device
select avg(num) from root.** order by max_value(floatNum) desc,device asc, avg(num) asc, time desc align by device
select avg(num+floatNum) from root.** order by time,avg(num+floatNum) align by device
select avg(num) from root.** order by time,avg(num+floatNum) align by device
select avg(num+floatNum) from root.** order by time,avg(num) align by device
select num, top_k(num, 'k'='2'), bottom_k(bigNum, 'k'='2') from root.sg.d order by top_k(num, 'k'='2') nulls first, bottom_k(bigNum, 'k'='2') nulls first
select num, top_k(num, 'k'='2'), bottom_k(bigNum, 'k'='2') from root.sg.d order by top_k(num, 'k'='2'), bottom_k(bigNum, 'k'='2')
select num from root.sg.d order by avg(bigNum)
select avg(num) from root.sg.d order by bigNum
select bigNum,floatNum from table0 order by s1
select bigNum,floatNum from root.** order by bigNum
select last bigNum,floatNum from root.** order by root.sg.d.bigNum
select last bigNum,num from root.** order by value, timeseries
select last bigNum,num from root.** order by timeseries desc
select last bigNum,num from root.** order by timeseries desc, value asc
select last bigNum,num from root.** order by value, timeseries desc
select last bigNum,num from root.** order by datatype, timeseries desc
CREATE DATABASE "db0"
USE "db0"
USE "db0"
