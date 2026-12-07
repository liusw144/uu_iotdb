insert into root.sg.d1(time, s1) values (1,1)
insert into root.sg.d1(time, s1) values (2,2)
insert into root.sg.d1(time, s1) values (3,3)
insert into root.sg.d1(time, s1) values (4,4)
insert into root.sg.d1(time, s1) values (5,5)
insert into root.sg.d1(time, s1) values (6,6)
select EQUAL_SIZE_BUCKET_M4_SAMPLE(s1,'proportion'='1') from root.sg.d1
