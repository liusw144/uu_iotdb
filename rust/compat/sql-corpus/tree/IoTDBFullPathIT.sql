INSERT INTO root.test(time,s1) VALUES(1,1)
select root.test.s1 from root.**
select s1 from root.** where root.test.s1 is not null
select s1 from root.** where root.test.s1 not in (2,3)
select count(s1) from root.** having count(root.test.s1) not in (1,2)
