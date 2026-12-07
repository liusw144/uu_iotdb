SET SQL_DIALECT=tree
CREATE TIMESERIES root.test_auth_tree.dev1.s1 WITH DATATYPE=INT32
INSERT INTO root.test_auth_tree.dev1(time, s1) VALUES(1, 100)
SET SQL_DIALECT=table
CREATE USER test_user 'Test_user@336699!'
CREATE ROLE test_role
CREATE USER ha_user 'Ha_user@123456!'
CREATE USER must succeed
ALTER USER test_user SET PASSWORD 'New_pass@2024Pwd!'
LIST USER
ALTER USER test_user RENAME TO renamed_user
LIST USER
LIST USER should return results
LIST USER
CREATE ROLE ha_role
CREATE ROLE must succeed
GRANT ROLE ha_role TO renamed_user
LIST ROLE OF USER renamed_user should contain ha_role
GRANT ROLE test_role TO renamed_user
GRANT ROLE must succeed
GRANT SELECT ON TABLE must succeed
GRANT INSERT ON TABLE must succeed
REVOKE INSERT ON TABLE must succeed
REVOKE SELECT ON TABLE must succeed
GRANT SYSTEM TO USER renamed_user
GRANT SYSTEM must succeed
REVOKE SYSTEM FROM USER renamed_user
REVOKE SYSTEM must succeed
start to test high availability of GRANT SELECT ON TABLE TO ROLE (table model)
GRANT SELECT ON TABLE TO ROLE must succeed
start to test high availability of REVOKE SELECT ON TABLE FROM ROLE (table model)
REVOKE SELECT ON TABLE FROM ROLE must succeed
SET SQL_DIALECT=tree
GRANT READ_DATA ON root.test_auth_tree.** TO USER renamed_user
GRANT READ_DATA must succeed
GRANT WRITE_DATA ON root.test_auth_tree.** TO USER renamed_user
GRANT WRITE_DATA must succeed
REVOKE WRITE_DATA ON root.test_auth_tree.** FROM USER renamed_user
REVOKE WRITE_DATA must succeed
REVOKE READ_DATA ON root.test_auth_tree.** FROM USER renamed_user
REVOKE READ_DATA must succeed
SET SQL_DIALECT=table
start to test high availability of GRANT READ_DATA TO ROLE (tree model)
SET SQL_DIALECT=tree
GRANT READ_DATA ON root.test_auth_tree.** TO ROLE test_role
GRANT READ_DATA ON TO ROLE must succeed
start to test high availability of REVOKE READ_DATA FROM ROLE (tree model)
REVOKE READ_DATA ON root.test_auth_tree.** FROM ROLE test_role
REVOKE READ_DATA ON FROM ROLE must succeed
SET SQL_DIALECT=table
REVOKE ROLE test_role FROM renamed_user
REVOKE ROLE must succeed
DROP ROLE ha_role
DROP ROLE must succeed
DROP USER renamed_user
DROP USER renamed_user must succeed
DROP USER ha_user
DROP USER ha_user must succeed
LIST USER
LIST ROLE
SELECT should succeed
SELECT should fail
INSERT should fail
SELECT * FROM root.test_auth_tree.dev1
INSERT INTO root.test_auth_tree.dev1(time, s1) VALUES(2, 200)
