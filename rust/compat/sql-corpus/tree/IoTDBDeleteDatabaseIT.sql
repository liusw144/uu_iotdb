CREATE DATABASE root.ln.wf01.wt01
CREATE DATABASE root.ln.wf01.wt02
CREATE DATABASE root.ln.wf01.wt03
CREATE DATABASE root.ln.wf01.wt04
DELETE DATABASE root.ln.wf01.wt01
SHOW DATABASES root.ln.**
CREATE DATABASE root.ln1.wf01.wt01
CREATE DATABASE root.ln1.wf01.wt02
CREATE DATABASE root.ln1.wf02.wt03
CREATE DATABASE root.ln1.wf02.wt04
DELETE DATABASE root.ln1.wf01.wt01, root.ln1.wf02.wt03
SHOW DATABASES root.ln1.**
CREATE DATABASE root.ln2.wf01.wt01
DELETE DATABASE root.ln2.wf01.wt02
CREATE DATABASE root.ln3.wf01.wt01
CREATE DATABASE root.ln3.wf01.wt02
CREATE DATABASE root.ln3.wf02.wt03
CREATE DATABASE root.ln3.wf02.wt04
DELETE DATABASE root.ln3.wf02.*
SHOW DATABASES root.ln3.**
CREATE DATABASE root.ln4.wf01.wt01
CREATE DATABASE root.ln4.wf01.wt02
CREATE DATABASE root.ln4.wf02.wt03
CREATE DATABASE root.ln4.wf02.wt04
DELETE DATABASE root.**
SHOW DATABASES
insert into root.sg1.d1(time,s1) values(1,1)
flush
select count(*) from root.sg1.**
delete database root.sg1
insert into root.sg1.sdhkajhd(time,s1) values(1,1)
flush
select count(*) from root.sg1.**
insert into root.sg1.d1(s1) values(1)
insert into root.sg2(s2) values(1)
select last(s1) from root.sg1.d1
select last(s2) from root.sg2
insert into root.sg1.d1(s1) values(1)
insert into root.sg2(s2) values(1)
delete database root.**
insert into root.sg1.d1(s1) values("2001-08-01")
insert into root.sg2(s2) values("2001-08-01")
