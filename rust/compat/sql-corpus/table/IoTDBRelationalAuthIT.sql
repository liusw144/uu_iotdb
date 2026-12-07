LIST USER
LIST ROLE
SHOW DATABASES
create user testuser 'password123456'
LIST USER
create database testdb
GRANT SECURITY to user testuser
GRANT MANAGE_USER to user testuser
GRANT MANAGE_DATABASE to user testuser
GRANT read_data on database db1 to user testuser
GRANT MAINTAIN to user testuser
GRANT MANAGE_ROLE to user testuser
GRANT SELECT ON ANY TO USER testuser
GRANT INSERT ON ANY TO USER testuser
GRANT DELETE ON ANY TO USER testuser
GRANT SELECT ON TABLE TB to user testuser
GRANT SELECT ON DATABASE TESTDB TO USER testuser
GRANT SELECT ON DATABASE TESTDB TO USER testuser WITH GRANT OPTION
use testdb
GRANT SELECT ON TABLE TB to user testuser
GRANT INSERT ON TABLE TB to user testuser with grant option
GRANT DROP ON testdb.tb to user testuser with grant option
LIST PRIVILEGES OF USER testuser
create role testrole
GRANT ROLE testrole to testuser
LIST USER OF ROLE testrole
LIST ROLE OF USER testuser
create user testuser 'password123456'
create user testuser2 'password123456'
create role testrole
create database testdb
CREATE USER root 'password'
CREATE role root
GRANT ROLE testrole to root
GRANT MANAGE_USER to root
GRANT SECURITY to user testuser with grant option
use testdb
GRANT SELECT ON TABLE TB to user testuser
GRANT INSERT ON TABLE TB to user testuser
GRANT INSERT ON DATABASE testdb to user testuser
GRANT ALTER ON ANY to user testuser
GRANT DROP ON TABLE TB to user testuser2 with grant option
GRANT CREATE ON TABLE TB to user testuser2 with grant option
GRANT DROP ON DATABASE testdb to user testuser2 with grant option
GRANT SELECT ON ANY to user testuser2 with grant option
GRANT ROLE testrole to testuser
CREATE ROLE testrole2
GRANT ROLE testrole2 to testuser
List privileges of user testuser
List privileges of role testrole
List privileges of role testrole2
CREATE USER testuser3 'password123456'
GRANT drop on database testdb to user testuser3
GRANT SELECT ON database testdb to user testuser3
List privileges of user testuser3
REVOKE SELECT ON DATABASE testdb from user testuser3
List privileges of user testuser3
create database testdb
create user test 'password123456'
create role test
use testdb
drop database testdb
drop user test
drop role test
create user test 'password123456'
create user test2 'password123456'
grant all to user test
grant all to user test2 with grant option
revoke SELECT ON ANY from user test
create role role1
grant all to role role1 with grant option
List privileges of user test
List privileges of role role1
GRANT ALL to user test
REVOKE ALL from user test
GRANT ALL to user test
revoke SECURITY from user test2
GRANT ALL to user test2
REVOKE ALL to user test2
REVOKE ALL FROM USER test
List privileges of user test
GRANT ALL ON db1.test TO USER test
GRANT ALL ON DATABASE db2 TO USER test with grant option
List privileges of user test
REVOKE ALL FROM USER test
List privileges of user test
create user testuser 'password123456'
create user "!@#$%^*()_+-=1" 'password123456'
create user "!@#$%^*()_+-=2" '!@#$%^*()_+-='
create role "!@#$%^*()_+-=3"
List user
List role
GRANT role "!@#$%^*()_+-=3" to "!@#$%^*()_+-=1"
ALTER user "!@#$%^*()_+-=1" set password '!@#$%^*()_+-='
List role of user "!@#$%^*()_+-=1"
ALTER USER nonExist SET PASSWORD 'asdfer1124566'
create user __badx 'password123456'
create user gooduser 'password123456'
ALTER USER gooduser RENAME TO __badx
DROP USER gooduser
grant select on database __audit to user user2
grant select on table __audit.t1 to user user2
revoke select on table __audit.t1 from user user2
grant select on table __audit.t1 to role role1
revoke select on table __audit.t1 from role role1
