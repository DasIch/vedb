import java.sql.*;
import java.util.Properties;
import org.postgresql.core.BaseConnection;

/** Print the metadata rows, including JDBC NULLABLE and IS_NULLABLE values. */
public class Metadata {
    static void report(String label, ResultSet rs) throws SQLException {
        try (rs) {
            var md = rs.getMetaData();
            System.out.print(label);
            for (int i = 1; i <= md.getColumnCount(); i++)
                System.out.printf("|%s:%s", md.getColumnLabel(i), md.getColumnTypeName(i));
            System.out.println();
            while (rs.next()) {
                for (int i = 1; i <= md.getColumnCount(); i++)
                    System.out.print("|" + rs.getString(i));
                System.out.println();
            }
        }
    }

    static void inspect(DatabaseMetaData meta, String schema, String table) throws SQLException {
        String pattern = table.replace("_", "\\_").replace("%", "\\%");
        report("tables", meta.getTables(null, schema, pattern, new String[]{"TABLE"}));
        report("columns", meta.getColumns(null, schema, pattern, "%"));
        report("keys", meta.getPrimaryKeys(null, schema, table));
        report("indexes", meta.getIndexInfo(null, schema, table, false, false));
    }

    public static void main(String[] args) throws SQLException {
        var props = new Properties();
        props.setProperty("user", args[1]);
        props.setProperty("password", System.getenv("JDBC_PASSWORD"));
        props.setProperty("socketTimeout", "10");
        props.setProperty("assumeMinServerVersion", "18");
        try (var db = DriverManager.getConnection(args[0], props)) {
            var meta = db.getMetaData();
            if (!meta.getDriverVersion().equals("42.7.7")) throw new AssertionError(meta.getDriverVersion());
            var types = db.unwrap(BaseConnection.class).getTypeInfo();
            for (var name : new String[]{"int4", "text", "varchar", "missing_type"})
                System.out.printf("%s:%d%n", name, types.getPGType(name));
            inspect(meta, "public", "visible");
            inspect(meta, "east", "a_b");
            inspect(meta, "west", "a_b");
            inspect(meta, "east", "a%b");
            if (args[2].equals("ddl")) {
                db.setAutoCommit(false);
                try (var statement = db.createStatement()) {
                    for (boolean commit : new boolean[]{false, true}) {
                        statement.execute("alter table east.a_b rename to renamed");
                        inspect(meta, "east", "renamed");
                        if (commit) db.commit(); else db.rollback();
                        inspect(meta, "east", "a_b");
                    }
                }
            }
            inspect(meta, "east", "renamed");
        }
    }
}
