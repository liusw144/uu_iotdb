select s2, s3 from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select s2, s3 from root.sg1.d1 where 9 <= s2 - 1 and 30 > s2
select s2, s3 from root.sg1.d1 where 9 <= s2 - 1 and 30 > s2 and 19 < time
select s3 from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select s2 from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select s2 from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30 offset 3 limit 2
select s2, s3 + 1 from root.sg1.d1 where s3 + 1 > 16
select s2 from root.sg1.d1 where s3 + 1 > 16
select s3 from root.sg1.d1 where s3 + 1 > 16
select s3 from root.sg1.d1 where s3 + 1 > 16 limit 3
select s2, s3 from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select s3 from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select s2 from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select s2 from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30 limit 3 offset 2
select s2, s3 from root.sg1.d2 where s3 + 1 > 16
select s2 from root.sg1.d2 where s3 + 1 > 16
select s3 from root.sg1.d2 where s3 + 1 > 16
select s3 from root.sg1.d2 where s3 + 1 > 16 offset 10
select s2, s3 from root.sg1.d1, root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select count(s2), count(s3) from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select count(s3) from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select count(s2) from root.sg1.d1 where s2 - 1 >= 9 and s2 < 30
select count(s2), count(s3 + 1) from root.sg1.d1 where s3 + 1 > 16
select count(s2) from root.sg1.d1 where s3 + 1 > 16
select count(s3) from root.sg1.d1 where s3 + 1 > 16
select count(s2), count(s3) from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select count(s3) from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select count(s2) from root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select count(s2), count(s3) from root.sg1.d2 where s3 + 1 > 16
select count(s2) from root.sg1.d2 where s3 + 1 > 16
select count(s3) from root.sg1.d2 where s3 + 1 > 16
select count(s2), count(s3) from root.sg1.d1, root.sg1.d2 where s2 - 1 >= 9 and s2 < 30
select s2, s3 from root.sg1.d1, root.sg1.d2 where s2 - 1 >= 9 and s2 < 30 order by device desc align by device
select s2, s3 + 1 from root.sg1.d1, root.sg1.d2 where s3 + 1 > 16 align by device
select count(s2), sum(s3) from root.sg1.d1, root.sg1.d2 where s2 - 1 >= 9 and s2 < 30 order by device desc align by device
select count(s2), sum(s3 + 1) from root.sg1.d1, root.sg1.d2 where s3 + 1 > 16 align by device
