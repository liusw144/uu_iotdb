create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
create timeseries root.turbine.d2.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d2.s2(status) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
show timeseries root.turbine.**
create timeseries root.turbine.d2.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d2.s2(status) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
show timeseries root.turbine.**
create timeseries root.turbine.d3.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d3.s2(temperature) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
create timeseries root.turbine.d4.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d4.temperature with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
create timeseries root.turbine.d5.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d5.s2(s1) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
create timeseries root.turbine.d6.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.d6.temperature
create timeseries root.turbine.d1.s1(temperature1) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
create timeseries root.turbine.d1.s2(temperature2) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
create timeseries root.turbine.d1.s3(temperature3) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.d1.** where TAGS(tag1)='v1' limit 2 offset 1
create timeseries root.turbine.d7.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d7.s2(status) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
show timeseries root.turbine.**
delete timeseries root.turbine.d7.s2
show timeseries root.turbine.**
create timeseries root.turbine.d7.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='t1', 'tag2'='t2') attributes('attr1'='a1', 'attr2'='a2')
create timeseries root.turbine.d7.s2(status) with datatype=INT32, encoding=RLE tags('tag2'='t2', 'tag3'='t3') attributes('attr3'='a3', 'attr4'='a4')
show timeseries root.turbine.**
delete timeseries root.turbine.d7.status
show timeseries root.turbine.**
create timeseries root.turbine.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine this is a test1') attributes('H_Alarm'='100', 'M_Alarm'='50')
create timeseries root.turbine.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine this is a test2') attributes('H_Alarm'='99.9', 'M_Alarm'='44.4')
create timeseries root.turbine.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='turbine this is a test3') attributes('H_Alarm'='9', 'M_Alarm'='5')
create timeseries root.turbine.d2.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine d2 this is a test1') attributes('MaxValue'='100', 'MinValue'='1')
create timeseries root.turbine.d2.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine d2 this is a test2') attributes('MaxValue'='99.9', 'MinValue'='44.4')
create timeseries root.turbine.d2.s3(status) with datatype=INT32, encoding=RLE tags('description'='turbine d2 this is a test3') attributes('MaxValue'='9', 'MinValue'='5')
create timeseries root.ln.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='c', 'description'='ln this is a test1') attributes('H_Alarm'='1000', 'M_Alarm'='500')
create timeseries root.ln.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='w', 'description'='ln this is a test2') attributes('H_Alarm'='9.9', 'M_Alarm'='4.4')
create timeseries root.ln.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='ln this is a test3') attributes('H_Alarm'='90', 'M_Alarm'='50')
show timeseries
show timeseries where TAGS(unit)='f'
create timeseries root.turbine.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine this is a test1') attributes('H_Alarm'='100', 'M_Alarm'='50')
create timeseries root.turbine.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine this is a test2') attributes('H_Alarm'='99.9', 'M_Alarm'='44.4')
create timeseries root.turbine.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='turbine this is a test3') attributes('H_Alarm'='9', 'M_Alarm'='5')
create timeseries root.turbine.d2.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine d2 this is a test1') attributes('MaxValue'='100', 'MinValue'='1')
create timeseries root.turbine.d2.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine d2 this is a test2') attributes('MaxValue'='99.9', 'MinValue'='44.4')
create timeseries root.turbine.d2.s3(status) with datatype=INT32, encoding=RLE tags('description'='turbine d2 this is a test3') attributes('MaxValue'='9', 'MinValue'='5')
create timeseries root.ln.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='ln this is a test1') attributes('H_Alarm'='1000', 'M_Alarm'='500')
create timeseries root.ln.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='w', 'description'='ln this is a test2') attributes('H_Alarm'='9.9', 'M_Alarm'='4.4')
create timeseries root.ln.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='ln this is a test3') attributes('H_Alarm'='90', 'M_Alarm'='50')
show timeseries root.turbine.** where TAGS(unit)='f'
show timeseries root.turbine.** where TAGS(unit)='f'
show timeseries root.turbine where TAGS(unit)='c'
create timeseries root.turbine.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine this is a test1') attributes('H_Alarm'='100', 'M_Alarm'='50')
create timeseries root.turbine.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine this is a test2') attributes('H_Alarm'='99.9', 'M_Alarm'='44.4')
create timeseries root.turbine.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='turbine this is a test3') attributes('H_Alarm'='9', 'M_Alarm'='5')
create timeseries root.turbine.d2.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine d2 this is a test1') attributes('MaxValue'='100', 'MinValue'='1')
create timeseries root.turbine.d2.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine d2 this is a test2') attributes('MaxValue'='99.9', 'MinValue'='44.4')
create timeseries root.turbine.d2.s3(status) with datatype=INT32, encoding=RLE tags('description'='turbine d2 this is a test3') attributes('MaxValue'='9', 'MinValue'='5')
create timeseries root.ln.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='ln this is a test1') attributes('H_Alarm'='1000', 'M_Alarm'='500')
create timeseries root.ln.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='w', 'description'='ln this is a test2') attributes('H_Alarm'='9.9', 'M_Alarm'='4.4')
create timeseries root.ln.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='ln this is a test3') attributes('H_Alarm'='90', 'M_Alarm'='50')
delete timeseries root.turbine.d2.s0
show timeseries where TAGS(unit)='f'
create timeseries root.turbine.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine this is a test1') attributes('H_Alarm'='100', 'M_Alarm'='50')
create timeseries root.turbine.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine this is a test2') attributes('H_Alarm'='99.9', 'M_Alarm'='44.4')
create timeseries root.turbine.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='turbine this is a test3') attributes('H_Alarm'='9', 'M_Alarm'='5')
create timeseries root.turbine.d2.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine d2 this is a test1') attributes('MaxValue'='100', 'MinValue'='1')
create timeseries root.turbine.d2.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine d2 this is a test2') attributes('MaxValue'='99.9', 'MinValue'='44.4')
create timeseries root.turbine.d2.s3(status) with datatype=INT32, encoding=RLE tags('description'='turbine d2 this is a test3') attributes('MaxValue'='9', 'MinValue'='5')
create timeseries root.ln.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='ln this is a test1') attributes('H_Alarm'='1000', 'M_Alarm'='500')
create timeseries root.ln.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='w', 'description'='ln this is a test2') attributes('H_Alarm'='9.9', 'M_Alarm'='4.4')
create timeseries root.ln.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='ln this is a test3') attributes('H_Alarm'='90', 'M_Alarm'='50')
show timeseries where TAGS(description) contains 'test1'
show timeseries root.ln.** where TAGS(description) contains 'test1'
create timeseries root.turbine.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine this is a test1') attributes('H_Alarm'='100', 'M_Alarm'='50')
create timeseries root.turbine.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine this is a test2') attributes('H_Alarm'='99.9', 'M_Alarm'='44.4')
create timeseries root.turbine.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='turbine this is a test3') attributes('H_Alarm'='9', 'M_Alarm'='5')
create timeseries root.turbine.d2.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='f', 'description'='turbine d2 this is a test1') attributes('MaxValue'='100', 'MinValue'='1')
create timeseries root.turbine.d2.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='kw', 'description'='turbine d2 this is a test2') attributes('MaxValue'='99.9', 'MinValue'='44.4')
create timeseries root.turbine.d2.s3(status) with datatype=INT32, encoding=RLE tags('description'='turbine d2 this is a test3') attributes('MaxValue'='9', 'MinValue'='5')
create timeseries root.ln.d0.s0(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='c', 'description'='ln this is a test1') attributes('H_Alarm'='1000', 'M_Alarm'='500')
create timeseries root.ln.d0.s1(power) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('unit'='w', 'description'='ln this is a test2') attributes('H_Alarm'='9.9', 'M_Alarm'='4.4')
create timeseries root.ln.d1.s0(status) with datatype=INT32, encoding=RLE tags('description'='ln this is a test3') attributes('H_Alarm'='90', 'M_Alarm'='50')
show timeseries where TAGS(H_Alarm)='90'
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('tag1'='v1', 'attr2'='v2')
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY tags('tag1'='v1', 'tag2'='v2') attributes('attr1'='v1', 'attr2'='v2')
show timeseries root.turbine.**
delete database root.turbine
show timeseries where TAGS(tag1)='v1'
create timeseries root.turbine.d1.s1(temperature) with datatype=FLOAT, encoding=RLE, compression=SNAPPY
insert into root.turbine.d1(timestamp, temperature) values(1,36.5)
select s1, temperature from root.turbine.d1
