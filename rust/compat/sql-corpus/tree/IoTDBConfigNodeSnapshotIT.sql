create cq testCq1 BEGIN select s1 into root.backup.d1(s1) from root.sg.d1 END
create cq testCq2 BEGIN select s1 into root.backup.d2(s1) from root.sg.d2 END
select s1 into root.backup.d1(s1) from root.sg.d1
select s1 into root.backup.d2(s1) from root.sg.d2
