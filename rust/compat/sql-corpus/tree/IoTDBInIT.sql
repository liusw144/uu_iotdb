CREATE DATABASE root.ln
CREATE DATABASE root.sg
create timeseries root.sg.d1.s1.qrcode with datatype=TEXT,encoding=PLAIN
insert into root.sg.d1.s1(timestamp,qrcode) values(1509465600000,'qrcode001')
insert into root.sg.d1.s1(timestamp,qrcode) values(1509465660000,'qrcode002')
insert into root.sg.d1.s1(timestamp,qrcode) values(1509465720000,'qrcode003')
insert into root.sg.d1.s1(timestamp,qrcode) values(1509465780000,'qrcode004')
create timeseries root.sg.d1.s2.qrcode with datatype=TEXT,encoding=PLAIN
insert into root.sg.d1.s2(timestamp,qrcode) values(1509465720000,'qrcode002')
insert into root.sg.d1.s2(timestamp,qrcode) values(1509465780000,'qrcode003')
insert into root.sg.d1.s2(timestamp,qrcode) values(1509465840000,'qrcode004')
insert into root.sg.d1.s2(timestamp,qrcode) values(1509465900000,'qrcode005')
create timeseries root.sg.d2.s1.qrcode with datatype=TEXT,encoding=PLAIN
insert into root.sg.d2.s1(timestamp,qrcode) values(1509465780000,'qrcode002')
insert into root.sg.d2.s1(timestamp,qrcode) values(1509465840000,'qrcode003')
insert into root.sg.d2.s1(timestamp,qrcode) values(1509465900000,'qrcode004')
insert into root.sg.d2.s1(timestamp,qrcode) values(1509465960000,'qrcode005')
create timeseries root.test.s1 with datatype=INT32,encoding=PLAIN
create timeseries root.test.s2 with datatype=INT64,encoding=PLAIN
create timeseries root.test.s3 with datatype=FLOAT,encoding=PLAIN
create timeseries root.test.s4 with datatype=DOUBLE,encoding=PLAIN
create timeseries root.test.s5 with datatype=BOOLEAN,encoding=PLAIN
select * from root.** where s1 in ("test")
select * from root.** where s2 in ("test")
select * from root.** where s3 in ("test")
select * from root.** where s4 in ("test")
select * from root.** where s5 in ("test")
select qrcode from root.sg.d1.* where qrcode in ('qrcode002', 'qrcode003')
select qrcode from root.sg.*.* where qrcode in ('qrcode002', 'qrcode003', 'qrcode004')
select qrcode from root.sg.*.* where qrcode in ('qrcode002', 'qrcode004') align by device
