use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_datanode::{
    md5_hex, Authorizer, SystemPrivilege, TablePrivilege, TableScope, TreePrivilege,
};
use tempfile::TempDir;

#[test]
fn rbac_auth_tree_and_table_privileges_and_restart_persistence() {
    // 1. Verify MD5 password hash matches Java AuthUtils.encryptPassword("root").
    assert_eq!(md5_hex(b"root"), "63a9f0ea7bb98050796b649e85481845");

    let dir = TempDir::new().unwrap();
    {
        let auth = Authorizer::open(dir.path()).unwrap();

        // Root login works; wrong password -> WrongLoginPassword (801); unknown user -> UserNotExist (804).
        auth.authenticate("root", "root").unwrap();
        assert_eq!(
            auth.authenticate("root", "wrong")
                .unwrap_err()
                .status_code(),
            TSStatusCode::WrongLoginPassword
        );
        assert_eq!(
            auth.authenticate("ghost", "1234")
                .unwrap_err()
                .status_code(),
            TSStatusCode::UserNotExist
        );
        assert_eq!(
            auth.drop_user("root").unwrap_err().status_code(),
            TSStatusCode::NoPermission
        );

        // Create user & role.
        auth.create_user("alice", "pass1234").unwrap();
        auth.create_role("analyst").unwrap();
        auth.grant_role_to_user("analyst", "alice").unwrap();

        // Tree-model path-level privileges (direct + via role).
        auth.grant_role_tree_privilege("analyst", "root.sg1.**", TreePrivilege::ReadData)
            .unwrap();
        auth.grant_user_tree_privilege("alice", "root.sg1.d1.*", TreePrivilege::WriteData)
            .unwrap();

        assert!(auth
            .check_tree_privilege(
                "alice",
                &PartialPath::parse("root.sg1.d1.s1").unwrap(),
                TreePrivilege::ReadData
            )
            .is_ok());
        assert!(auth
            .check_tree_privilege(
                "alice",
                &PartialPath::parse("root.sg1.d1.s1").unwrap(),
                TreePrivilege::WriteData
            )
            .is_ok());
        assert_eq!(
            auth.check_tree_privilege(
                "alice",
                &PartialPath::parse("root.sg2.d1.s1").unwrap(),
                TreePrivilege::ReadData
            )
            .unwrap_err()
            .status_code(),
            TSStatusCode::NoPermission
        );

        // Table-model database & table privileges (via role).
        auth.grant_role_table_privilege(
            "analyst",
            TableScope::Table {
                database: "db1".to_string(),
                table: "metrics".to_string(),
            },
            TablePrivilege::Select,
        )
        .unwrap();
        auth.grant_user_system_privilege("alice", SystemPrivilege::UseUdf)
            .unwrap();

        assert!(auth
            .check_table_privilege("alice", "db1", Some("metrics"), TablePrivilege::Select)
            .is_ok());
        assert_eq!(
            auth.check_table_privilege("alice", "db1", Some("metrics"), TablePrivilege::Insert)
                .unwrap_err()
                .status_code(),
            TSStatusCode::NoPermission
        );
        assert_eq!(
            auth.check_table_privilege("alice", "db2", Some("metrics"), TablePrivilege::Select)
                .unwrap_err()
                .status_code(),
            TSStatusCode::NoPermission
        );
        assert!(auth
            .check_system_privilege("alice", SystemPrivilege::UseUdf)
            .is_ok());
        assert_eq!(
            auth.check_system_privilege("alice", SystemPrivilege::ManageUser)
                .unwrap_err()
                .status_code(),
            TSStatusCode::NoPermission
        );

        // Alter password & verify.
        auth.alter_user_password("alice", "newpass99").unwrap();
        assert_eq!(
            auth.authenticate("alice", "pass1234")
                .unwrap_err()
                .status_code(),
            TSStatusCode::WrongLoginPassword
        );
        auth.authenticate("alice", "newpass99").unwrap();
    }

    // 2. Restart recovery from auth.snapshot.
    {
        let recovered = Authorizer::open(dir.path()).unwrap();
        recovered.authenticate("alice", "newpass99").unwrap();
        assert!(recovered
            .check_tree_privilege(
                "alice",
                &PartialPath::parse("root.sg1.d9.s1").unwrap(),
                TreePrivilege::ReadData
            )
            .is_ok());
        assert!(recovered
            .check_table_privilege("alice", "db1", Some("metrics"), TablePrivilege::Select)
            .is_ok());

        // Revoke role -> inherited permissions immediately disappear!
        recovered.revoke_role_from_user("analyst", "alice").unwrap();
        assert_eq!(
            recovered
                .check_table_privilege("alice", "db1", Some("metrics"), TablePrivilege::Select)
                .unwrap_err()
                .status_code(),
            TSStatusCode::NoPermission
        );
    }
}
