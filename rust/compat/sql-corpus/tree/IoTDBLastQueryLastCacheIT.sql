create aligned timeseries root.ln_1.tb_6141(machineExit_BOOLEAN BOOLEAN encoding=RLE,`waterNH4-N_DOUBLE` DOUBLE encoding=GORILLA,status_BOOLEAN BOOLEAN encoding=RLE,11_TEXT TEXT encoding=PLAIN,waterInterval_DOUBLE DOUBLE encoding=GORILLA,content_TEXT TEXT encoding=PLAIN, machineOn_BOOLEAN BOOLEAN encoding=RLE,enum_INT32 INT32 encoding=RLE,waterTP_DOUBLE DOUBLE encoding=GORILLA,fluidVelocity_DOUBLE DOUBLE encoding=GORILLA,CO2_DOUBLE DOUBLE encoding=GORILLA,`switch_BOOLEAN` BOOLEAN encoding=RLE,code_DOUBLE DOUBLE encoding=GORILLA)
alter timeseries root.ln_1.tb_6141.machineExit_BOOLEAN upsert alias=machineExit
alter timeseries root.ln_1.tb_6141.fluidVelocity_DOUBLE upsert alias=fluidVelocity
alter timeseries root.ln_1.tb_6141.CO2_DOUBLE upsert alias=CO2
alter timeseries root.ln_1.tb_6141.machineOn_BOOLEAN upsert alias=machineOn
alter timeseries root.ln_1.tb_6141.waterInterval_DOUBLE upsert alias=waterInterval
alter timeseries root.ln_1.tb_6141.status_BOOLEAN upsert alias=status
alter timeseries root.ln_1.tb_6141.enum_INT32 upsert alias=enum
alter timeseries root.ln_1.tb_6141.waterTP_DOUBLE upsert alias=waterTP
alter timeseries root.ln_1.tb_6141.content_TEXT upsert alias=content
alter timeseries root.ln_1.tb_6141.`waterNH4-N_DOUBLE` upsert alias=`waterNH4-N`
alter timeseries root.ln_1.tb_6141.code_DOUBLE upsert alias=code
alter timeseries root.ln_1.tb_6141.11_TEXT upsert alias=`11`
alter timeseries root.ln_1.tb_6141.`switch_BOOLEAN` upsert alias=`switch`
insert into root.ln_1.tb_6141(time,waterInterval_DOUBLE) aligned values(1679365910000,10.0)
insert into root.ln_1.tb_6141(time,waterTP_DOUBLE) aligned values(1679365910000,15.0)
insert into root.ln_1.tb_6141(time,code_DOUBLE) aligned values(1679477545000,2.0)
insert into root.ln_1.tb_6141(time,content_TEXT) aligned values(1675995566000,52)
insert into root.ln_1.tb_6141(time,enum_INT32) aligned values(1675995566000,2)
insert into root.ln_1.tb_6141(time,fluidVelocity_DOUBLE) aligned values(1679365910000,15.0)
insert into root.ln_1.tb_6141(time,status_BOOLEAN) aligned values(1677033625000,true)
insert into root.ln_1.tb_6141(time,machineOn_BOOLEAN) aligned values(1675995566000,true)
insert into root.ln_1.tb_6141(time,machineExit_BOOLEAN) aligned values(1675995566000,false)
insert into root.ln_1.tb_6141(time,11_TEXT) aligned values(1679365910000,13)
insert into root.ln_1.tb_6141(time,CO2_DOUBLE) aligned values(1679365910000,12.0)
insert into root.ln_1.tb_6141(time,`waterNH4-N_DOUBLE`) aligned values(1679365910000,12.0)
insert into root.ln_1.tb_6141(time,`waterNH4-N_DOUBLE`) aligned values(1679365910000,12.0)
insert into root.ln_1.tb_6141(time,`switch_BOOLEAN`) aligned values(1675995566000,false)
create aligned timeseries root.sg(风机退出_BOOLEAN BOOLEAN encoding=RLE,`NH4-N_DOUBLE` DOUBLE encoding=GORILLA,膜产水状态_BOOLEAN BOOLEAN encoding=RLE,11_TEXT TEXT encoding=PLAIN,产水间歇运行时间设置_DOUBLE DOUBLE encoding=GORILLA,文本_TEXT TEXT encoding=PLAIN, 风机投入_BOOLEAN BOOLEAN encoding=RLE,枚举_INT32 INT32 encoding=RLE,出水TP_DOUBLE DOUBLE encoding=GORILLA,水管流速_DOUBLE DOUBLE encoding=GORILLA,CO2_DOUBLE DOUBLE encoding=GORILLA,`开关量-运行_BOOLEAN` BOOLEAN encoding=RLE,code_DOUBLE DOUBLE encoding=GORILLA)
insert into root.sg(time,code_DOUBLE) aligned values(1679477545000,2.0)
insert into root.sg(time,`NH4-N_DOUBLE`) aligned values(1679365910000,12.0)
create timeseries root.sg.d1.s1 with datatype=BLOB
insert into root.sg.d1(time,s1) values(1,X'cafebabe')
select last * from root.ln_1.tb_6141 order by timeseries
select last * from root.ln_1.tb_6141 order by timeseries desc
select last * from root.sg
select last * from root.ln_1.tb_6141 order by time desc, timeseries desc limit 1
select last s1 from root.sg.d1
insert into root.db1.g1.d3(time,s_3) values (1,1)
insert into root.db1.g1.d3(time,s_3) values (2,2)
insert into root.db1.g1.d3(time,s_3) values (3,3)
insert into root.db1.g1.d3(time,s_3) values (4,4)
insert into root.db1.g1.d3(time,s_1) values (1,1)
insert into root.db1.g1.d3(time,s_1) values (2,2)
select last s_1, s_3 from root.db1.g1.d3 where time > 2
insert into root.db1.g1.d4(time,s_3) aligned values (1,1)
insert into root.db1.g1.d4(time,s_3) aligned values (2,2)
insert into root.db1.g1.d4(time,s_3) aligned values (3,3)
insert into root.db1.g1.d4(time,s_3) aligned values (4,4)
insert into root.db1.g1.d4(time,s_1) aligned values (1,1)
insert into root.db1.g1.d4(time,s_1) aligned values (2,2)
select last s_1, s_3 from root.db1.g1.d4 where time > 2
