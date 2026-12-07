delete from root.sg1.d1.* where time <= 2
select s1, s2, s3 from root.sg1.d1 where time <= 4
select s1, s4 from root.sg1.d1 where time <= 2
insert into root.sg1.factory0.d1.group1(time, s_lat, s_son) aligned values (10,3.3,4.4),(20,13.3,14.4),(30,23.3,24.4),(40,43.3,44.4)
insert into root.sg1.factory0.d1.group1(time, s_lat, s_son, s_boolean) aligned values (10,3.3,4.4, true),(20,13.3,14.4, false),(30,23.3,24.4, true),(40,43.3,44.4, true)
select * from root.sg1.factory0.d1.group1
delete from root.sg1.factory0.d1.group1.* where time < 30
select * from root.sg1.factory0.d1.group1
