create user `thulab` 'passwd123456'
create role `admin`
grant role `admin` to `thulab`
grant WRITE, READ, SYSTEM, SECURITY on root.** to role `admin`
list user
create user `thulab` 'passwd123456'
create role `admin`
grant role `admin` to `thulab`
grant READ on root.ln.** to role `admin`
create user someUser 'passwd'
create timeseries root.noPermission.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN
show timeseries
list user
create user `thulab` 'passwD@123456'
grant READ on root.** to user thulab
create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)
create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)
start pipe a2b
insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)
select count(pressure) from root.vehicle.plane
CREATE DATABASE root.twostage_source
CREATE TIMESERIES root.twostage_source.d1.s1 WITH DATATYPE=INT32,ENCODING=RLE
CREATE DATABASE root.twostage_source
INSERT INTO root.twostage_source.d1(time,s1) VALUES (1,1),(2,2),(3,3)
create user `thulab` 'passwD@123456'
Create pipe without user shall succeed if use the current session
alter pipe a2b modify source ('username'='thulab')
Alter pipe shall fail if only user is specified
alter pipe a2b modify source ('username'='thulab', 'password'='passwD@123456')
Alter pipe shall not fail if user and password are specified
create database root.test
count databases
create database root.db
create timeSeries root.db.device.measurement int32
create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)
insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)
drop pipe a2b
create database root.db
count timeSeries root.db.**
grant SYSTEM on root.** to user thulab
create database root.test1
count databases root.test1
create timeSeries root.vehicle.car.temperature DOUBLE
insert into root.vehicle.car(temperature) values (36.5)
count timeSeries
create timeSeries root.vehicle.car.temperature DOUBLE
select count(temperature) from root.vehicle.car
select count(temperature) from root.vehicle.plane
alter pipe a2b modify source ('skipif'='')
create timeSeries root.vehicle.car.pressure DOUBLE
insert into root.vehicle.car(pressure) values (36.5)
select count(pressure) from root.vehicle.car
grant READ on root.** to user thulab
start pipe a2b
select count(pressure) from root.vehicle.car
Create pipe without user shall succeed if use the current session
revoke SYSTEM on root.** from user thulab
show pipes
create user `thulab` 'ST@ongpasswd123456'
create role `admin`
grant role `admin` to `thulab`
grant WRITE, READ, SYSTEM, SECURITY on root.** to role `admin`
create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)
create aligned timeSeries root.vehicle.plane(temperature DOUBLE, pressure INT32)
create pipe a2b ('sink'='write-back-sink', 'user'='thulab', 'password'='passwd')
insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)
select count(pressure) from root.vehicle.plane
alter user thulab set password 'newST@ongPassword'
insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)
select count(pressure) from root.vehicle.plane
alter user thulab account unlock
alter pipe a2b modify source ('password'='fake')
alter user thulab account unlock
alter pipe a2b modify source ('password'='newST@ongPassword')
alter pipe a2b
select count(pressure) from root.vehicle.plane
alter user thulab set password 'anotherST@ongPassword'
insert into root.vehicle.plane(temperature, pressure) values (36.5, 1103)
alter user thulab account unlock
alter user thulab set password 'newST@ongPassword'
alter pipe a2b
select count(pressure) from root.vehicle.plane
