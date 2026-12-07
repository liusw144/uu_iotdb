insert into root.sg.d1(time,s1,s2) aligned values(1,'test','test')
insert into root.sg.d1(time,s1,s2) aligned values(2,'test','test')
insert into root.sg.d1(time,s1,s2) aligned values(3,'test','test')
insert into root.sg.d1(time,s1,s2) aligned values(4,'test','test')
insert into root.sg.d1(time,s1,s3) aligned values(5,'test','test')
insert into root.sg.d1(time,s1,s2) aligned values(6,'test','test')
flush
insert into root.sg.d1(time,s1,s3) aligned values(7,'test','test')
