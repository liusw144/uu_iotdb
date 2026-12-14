import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

/**
 * Official Apache IoTDB 2.0.12 Java JDBC Driver live wire-compatibility smoke test against UU-IoTDB.
 *
 * Compile & run:
 *   javac -cp iotdb-jdbc-2.0.12-jar-with-dependencies.jar rust/scripts/JdbcSmokeTest.java
 *   java  -cp rust/scripts:iotdb-jdbc-2.0.12-jar-with-dependencies.jar JdbcSmokeTest 127.0.0.1 6667
 */
public class JdbcSmokeTest {
    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        String port = args.length > 1 ? args[1] : "6667";
        String url = "jdbc:iotdb://" + host + ":" + port + "/";

        Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");
        try (Connection conn = DriverManager.getConnection(url, "root", "root");
             Statement stmt = conn.createStatement()) {

            // 1. DDL + single INSERT
            stmt.execute("CREATE DATABASE root.jdbc_ci");
            stmt.execute("INSERT INTO root.jdbc_ci.d1(timestamp, temp) VALUES (1000, 25.5)");

            // 2. JDBC executeBatch() -> Thrift executeBatchStatement
            stmt.addBatch("INSERT INTO root.jdbc_ci.d1(timestamp, temp) VALUES (2000, 26.5)");
            stmt.addBatch("INSERT INTO root.jdbc_ci.d1(timestamp, temp) VALUES (3000, 27.5)");
            int[] counts = stmt.executeBatch();
            if (counts.length != 2) {
                throw new AssertionError("Expected 2 batch results, got " + counts.length);
            }

            // 3. SELECT query -> ResultSet
            int rows = 0;
            try (ResultSet rs = stmt.executeQuery("SELECT temp FROM root.jdbc_ci.d1")) {
                while (rs.next()) {
                    rows++;
                }
            }
            if (rows != 3) {
                throw new AssertionError("Expected 3 rows from JDBC SELECT, got " + rows);
            }

            // 4. DatabaseMetaData (used by DBeaver / DataGrip / Spring Boot)
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet catalogs = meta.getCatalogs()) {
                int dbCount = 0;
                while (catalogs.next()) {
                    dbCount++;
                }
                System.out.println("[OK] Official Java JDBC Driver passed (rows=" + rows + ", catalogs=" + dbCount + ")");
            }
        }
    }
}
