CREATE DATABASE root.test
create aligned timeseries root.test.employees.D001(name TEXT,Gender TEXT,Status BOOLEAN,employee_id INT32,salary DOUBLE,date_of_birth DATE,Contac_info string)
create aligned timeseries root.test.employees.D001(name TEXT,Gender TEXT,Status BOOLEAN,employee_id INT32,salary DOUBLE,date_of_birth DATE,Contac_info string)
create aligned timeseries root.test.employees.D002(name TEXT,Gender TEXT,Status BOOLEAN,employee_id INT32,salary DOUBLE,date_of_birth DATE,Contac_info string)
create aligned timeseries root.test.employees.D002(name TEXT,Gender TEXT,Status BOOLEAN,employee_id INT32,salary DOUBLE,date_of_birth DATE,Contac_info string)
create aligned timeseries root.test.employees.D003(name TEXT,Gender TEXT,Status BOOLEAN,employee_id INT32,salary DOUBLE,date_of_birth DATE,Contac_info string)
create aligned timeseries root.test.departments.D001(`1department_id` STRING,dep_name TEXT,dep_phone TEXT,dep_status BOOLEAN,dep_member INT32,employee_id INT32)
create aligned timeseries root.test.departments.D002(`1department_id` STRING,dep_name TEXT,dep_phone TEXT,dep_status BOOLEAN,dep_member INT32,employee_id INT32)
create aligned timeseries root.test.departments.D003(`1department_id` STRING,dep_name TEXT,dep_phone TEXT,dep_status BOOLEAN,dep_member INT32,employee_id INT32)
create aligned timeseries root.test.departments.D004(`1department_id` STRING,dep_name TEXT,dep_phone TEXT,dep_status BOOLEAN,dep_member INT32,employee_id INT32)
insert into root.test.employees.D001(time, name, gender, status, employee_id, salary, date_of_birth, contac_info) aligned values(1, 'Mary','Female', false, 1223, 5500.22, '1988-10-12', '133-1212-1234')
insert into root.test.employees.D001(time, name, gender, status, employee_id, salary, date_of_birth, contac_info) aligned values(2, 'John', 'Male', true, 40012, 8822, '1985-06-15', '130-1002-1334')
insert into root.test.employees.D002(time, name, gender, status, employee_id, salary, date_of_birth, contac_info) aligned values(3, 'Nancy', 'Female', true, 30112, 10002, '1983-08-15', '135-1302-1354')
insert into root.test.employees.D002(time, name, gender, status, employee_id, salary, date_of_birth, contac_info) aligned values(4, 'Jack', 'Male', false, 12212, 7000, '1990-03-26', '138-1012-1353')
insert into root.test.employees.D003(time, name, gender, status, employee_id, salary, date_of_birth, contac_info) aligned values(5, 'Linda', 'Female', false, 10212, 5600, '1995-06-15', '150-2003-1355')
insert into root.test.departments.D001(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(1,'销售部', '010-2271-2120', false, 1223,1223)
insert into root.test.departments.D001(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(2,'销售部', '010-2271-2120', false, 102, 40012)
insert into root.test.departments.D002(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(3,'客服部', '010-2077-2520', true, 220, 30112)
insert into root.test.departments.D002(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(4,'客服部', '010-2077-2520', true, 2012, 12212)
insert into root.test.departments.D003(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(5,'研发部', '010-3272-2310', true, 300, 10212)
insert into root.test.departments.D004(time, dep_name, dep_phone, dep_status, dep_member,employee_id) aligned values(6,'人事部', '010-3272-2312', true, 300, 10200)
FLUSH
CREATE DATABASE test_db
USE test_db
create view employees("`1department_id`" STRING TAG,name TEXT FIELD,Gender TEXT FIELD,Status BOOLEAN FIELD,employee_id INT32 FIELD,salary DOUBLE FIELD,date_of_birth DATE FIELD,Contac_info string FIELD) as root.test.employees.**
create view departments("`1department_id`" STRING TAG,dep_name TEXT FIELD,dep_phone TEXT FIELD,dep_status BOOLEAN FIELD,dep_member INT32 FIELD,employee_id INT32 FIELD) as root.test.departments.**
select "`1department_id`", dep_name from departments where not exists(select 1 from employees where employees."`1department_id`" = departments."`1department_id`")
