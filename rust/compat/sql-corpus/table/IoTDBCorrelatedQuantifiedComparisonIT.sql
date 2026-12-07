select s1 from table1 t1 where s1 >= any(select s1 from table3 t3 where t1.s1 = t3.s1 and s1 >= any(select s1 from table2 t2 where t2.s1 = t1.s1))
select s1 from table3 t3 where 30 = t3.s1 and s1 >= any(select s1 from table2 t2 where t2.s1 = t3.s1 limit 2)
