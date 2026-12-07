create database root.ln
create database root.db
set ttl to root.ln 3600000
create user `thulab` 'passwd123456'
create role `admin`
grant role `admin` to `thulab`
grant read on root.** to role `admin`
create schema template t1 (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
set schema template t1 to root.ln.wf01
set schema template t1 to root.db.wf01
create timeseries using schema template on root.ln.wf01.wt01
create timeseries using schema template on root.db.wf01.wt01
create timeseries root.ln.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, temperature, status) values (1800000000000, 23, true)
list user
list role
show databases root.ln
select * from root.ln.**
create timeseries using schema template on root.ln.wf01.wt02
count timeseries root.ln.**
create database root.ln
set ttl to root.ln 3600000
create user `thulab` 'passwd123456'
create role `admin`
grant role `admin` to `thulab`
grant read on root.** to role `admin`
grant system,security on root.** to role `admin`
create schema template t1 (temperature FLOAT encoding=RLE, status BOOLEAN encoding=PLAIN compression=SNAPPY)
set schema template t1 to root.ln.wf01
create timeseries using schema template on root.ln.wf01.wt01
create timeseries root.ln.wf02.wt01.status with datatype=BOOLEAN,encoding=PLAIN
insert into root.ln.wf01.wt01(time, temperature, status) values (1800000000000, 23, true)
list user of role `admin`
list privileges of role `admin`
show databases root.ln
select * from root.ln.**
CREATE ROLE test
list role
create database root.sg
create timeseries root.sg.a.b int32
create aligned timeseries root.sg.`apache|timecho-tag-attr`.d1(s1 INT32 tags(tag1=v1, tag2=v2) attributes(attr1=v1, attr2=v2), s2 DOUBLE tags(tag3=v3, tag4=v4) attributes(attr3=v3, attr4=v4))
show timeseries root.sg.**
