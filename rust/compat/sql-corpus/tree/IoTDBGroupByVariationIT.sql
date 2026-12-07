CREATE DATABASE root.ln.wf01.wt01
CREATE TIMESERIES root.ln.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.hardware WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1, 35.7, false, 11)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(2, 35.8, true, 22)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(3, 35.4, false, 33 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(4, 36.4, false, 44)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(5, 36.8, false, 55)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(10, 36.8, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(20, 37.8, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(30, 37.5, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(40, 37.4, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(50, 37.9, false, 550)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(100, 38.0, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(150, 38.8, true, 220)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(200, 38.6, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(250, 38.4, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(300, 38.3, false, 550)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(400, null, null, 0)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(440, null, null, 0)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(480, null, null, 0)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(500, 38.2, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(510, 37.5, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(520, 37.4, false, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(530, 36.8, false, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(540, 37.4, false, 550)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(580, 37.8, false, 110)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(590, 37.9, true, 220)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(600, 36.9, true, 330 )
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(610, 38.2, true, 440)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(620, 39.2, true, 550)
flush
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1500, 9.8, false, 666)
INSERT INTO root.ln.wf01.wt01(timestamp, temperature, status, hardware) values(1550, 10.2, true, 888)
flush
CREATE DATABASE root.ln.wf01.wt02
CREATE TIMESERIES root.ln.wf01.wt02.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt02.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt02.hardware WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1, 35.7, false, 11)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(2, 35.8, true, 22)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(3, 35.4, false, 33 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(4, 36.4, false, 44)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(5, 36.8, false, 55)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(10, 36.8, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(20, 37.8, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(30, 37.5, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(40, 37.4, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(50, 37.9, false, 550)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(100, 38.0, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(150, 38.8, true, 220)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(200, 38.6, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(250, 38.4, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(300, 38.3, false, 550)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(400, null, null, 0)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(440, null, null, 0)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(480, null, null, 0)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(500, 38.2, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(510, 37.5, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(520, 37.4, false, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(530, 36.8, false, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(540, 37.4, false, 550)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(580, 37.8, false, 110)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(590, 37.9, true, 220)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(600, 36.9, true, 330 )
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(610, 38.2, true, 440)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(620, 39.2, true, 550)
flush
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1500, 9.8, false, 666)
INSERT INTO root.ln.wf01.wt02(timestamp, temperature, status, hardware) values(1550, 10.2, true, 888)
flush
select count(status),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(temperature,1,ignoreNull=true)
select __endTime,count(status),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(temperature,1,ignoringNul=true)
select count(status),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(status)
select __endTime,count(status),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(status)
select count(hardware),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(temperature,1,ignoreNull=false)
select count(hardware),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(status,ignoreNull=false)
select __endTime,count(status),avg(temperature),sum(hardware) from root.** group by variation(temperature,1) align by device
select __endTime,count(status),avg(temperature),sum(hardware) from root.** group by variation(status) align by device
select avg(temperature) from root.ln.wf01.wt01 group by variation(*)
select avg(temperature) from root.ln.wf01.wt01 group by variation(avg(temperature))
select avg(temperature) from root.ln.wf01.wt01 group by variation(s1,2)
select avg(temperature) from root.ln.wf01.wt01 group by variation(s1,2) align by device
select avg(temperature) from root.ln.wf01.wt01 group by variation(root.ln.wf01.wt01.s1,2) align by device
select __endTime,count(status),avg(temperature),sum(hardware) from root.** group by variation(temperature,0.8) align by device
select __endTime,count(status),avg(temperature),sum(hardware) from root.** group by variation(temperature,0.8) having count(status)>=5 align by device
select __endTime,count(status),avg(temperature),sum(hardware) from root.ln.wf01.wt01 group by variation(temperature,0.8) having count(status)>=5
select first_value(temperature) from root.ln.wf01.wt01 group by variation(temperature,1)
