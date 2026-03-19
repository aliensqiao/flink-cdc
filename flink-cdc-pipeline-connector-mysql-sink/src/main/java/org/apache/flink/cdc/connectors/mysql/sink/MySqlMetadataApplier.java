package org.apache.flink.cdc.connectors.mysql.sink;

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.event.visitor.SchemaChangeEventVisitor;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.exceptions.UnsupportedSchemaChangeEventException;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeRoot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Applies schema changes (DDL) to target MySQL. */
public class MySqlMetadataApplier implements MetadataApplier {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlMetadataApplier.class);

    private final String url;
    private final String username;
    private final String password;
    private final String sinkDatabase;

    private Set<SchemaChangeEventType> enabledSchemaEvolutionTypes;

    public MySqlMetadataApplier(String url, String username, String password, String sinkDatabase) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.sinkDatabase = sinkDatabase;
        this.enabledSchemaEvolutionTypes = getSupportedSchemaEvolutionTypes();
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(
            Set<SchemaChangeEventType> schemaEvolutionTypes) {
        this.enabledSchemaEvolutionTypes = schemaEvolutionTypes;
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType schemaChangeEventType) {
        return enabledSchemaEvolutionTypes.contains(schemaChangeEventType);
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        Set<SchemaChangeEventType> supported = new HashSet<>();
        supported.add(SchemaChangeEventType.CREATE_TABLE);
        supported.add(SchemaChangeEventType.ADD_COLUMN);
        supported.add(SchemaChangeEventType.DROP_COLUMN);
        supported.add(SchemaChangeEventType.RENAME_COLUMN);
        supported.add(SchemaChangeEventType.TRUNCATE_TABLE);
        supported.add(SchemaChangeEventType.DROP_TABLE);
        return supported;
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent schemaChangeEvent)
            throws SchemaEvolveException {
        SchemaChangeEventVisitor.visit(
                schemaChangeEvent,
                addColumnEvent -> { applyAddColumn(addColumnEvent); return null; },
                alterColumnTypeEvent -> { applyAlterColumnType(alterColumnTypeEvent); return null; },
                createTableEvent -> { applyCreateTable(createTableEvent); return null; },
                dropColumnEvent -> { applyDropColumn(dropColumnEvent); return null; },
                dropTableEvent -> { applyDropTable(dropTableEvent); return null; },
                renameColumnEvent -> { applyRenameColumn(renameColumnEvent); return null; },
                truncateTableEvent -> { applyTruncateTable(truncateTableEvent); return null; });
    }

    // -----------------------------------------------------------------------
    // DDL helpers
    // -----------------------------------------------------------------------

    private void applyCreateTable(CreateTableEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();
        Schema schema = event.getSchema();

        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE IF NOT EXISTS `").append(db).append("`.`").append(table).append("` (\n");

        List<Column> columns = schema.getColumns();
        List<String> pkNames = schema.primaryKeys();

        for (int i = 0; i < columns.size(); i++) {
            Column col = columns.get(i);
            sb.append("  `").append(col.getName()).append("` ")
              .append(toMySqlType(col.getType()));
            if (!col.getType().isNullable()) {
                sb.append(" NOT NULL");
            }
            if (col.getComment() != null && !col.getComment().isEmpty()) {
                sb.append(" COMMENT '").append(col.getComment().replace("'", "\\'")).append("'");
            }
            if (i < columns.size() - 1 || !pkNames.isEmpty()) {
                sb.append(",\n");
            } else {
                sb.append("\n");
            }
        }

        if (!pkNames.isEmpty()) {
            sb.append("  PRIMARY KEY (")
              .append(pkNames.stream().map(pk -> "`" + pk + "`").collect(Collectors.joining(", ")))
              .append(")\n");
        }

        sb.append(") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");

        executeSql(event, "CREATE DATABASE IF NOT EXISTS `" + db + "`");
        executeSql(event, sb.toString());
        LOG.info("Created table {}.{}", db, table);
    }

    private void applyAddColumn(AddColumnEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();

        for (AddColumnEvent.ColumnWithPosition cwp : event.getAddedColumns()) {
            Column col = cwp.getAddColumn();
            String sql = String.format(
                    "ALTER TABLE `%s`.`%s` ADD COLUMN `%s` %s",
                    db, table, col.getName(), toMySqlType(col.getType()));
            executeSql(event, sql);
        }
        LOG.info("Added columns to {}.{}", db, table);
    }

    private void applyDropColumn(DropColumnEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();

        for (String col : event.getDroppedColumnNames()) {
            String sql = String.format(
                    "ALTER TABLE `%s`.`%s` DROP COLUMN `%s`", db, table, col);
            executeSql(event, sql);
        }
        LOG.info("Dropped columns from {}.{}", db, table);
    }

    private void applyRenameColumn(RenameColumnEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();

        for (Map.Entry<String, String> entry : event.getNameMapping().entrySet()) {
            String sql = String.format(
                    "ALTER TABLE `%s`.`%s` RENAME COLUMN `%s` TO `%s`",
                    db, table, entry.getKey(), entry.getValue());
            executeSql(event, sql);
        }
        LOG.info("Renamed columns in {}.{}", db, table);
    }

    private void applyAlterColumnType(AlterColumnTypeEvent event) throws SchemaEvolveException {
        throw new UnsupportedSchemaChangeEventException(event);
    }

    private void applyTruncateTable(TruncateTableEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();
        executeSql(event, String.format("TRUNCATE TABLE `%s`.`%s`", db, table));
        LOG.info("Truncated table {}.{}", db, table);
    }

    private void applyDropTable(DropTableEvent event) throws SchemaEvolveException {
        String db = resolveDb(event.tableId().getSchemaName());
        String table = event.tableId().getTableName();
        executeSql(event, String.format("DROP TABLE IF EXISTS `%s`.`%s`", db, table));
        LOG.info("Dropped table {}.{}", db, table);
    }

    // -----------------------------------------------------------------------
    // Type mapping: Flink CDC DataType -> MySQL DDL type string
    // -----------------------------------------------------------------------

    private String toMySqlType(DataType dataType) {
        DataTypeRoot root = dataType.getTypeRoot();
        switch (root) {
            case BOOLEAN:           return "TINYINT(1)";
            case TINYINT:           return "TINYINT";
            case SMALLINT:          return "SMALLINT";
            case INTEGER:           return "INT";
            case BIGINT:            return "BIGINT";
            case FLOAT:             return "FLOAT";
            case DOUBLE:            return "DOUBLE";
            case DECIMAL:
                org.apache.flink.cdc.common.types.DecimalType dt =
                        (org.apache.flink.cdc.common.types.DecimalType) dataType;
                return String.format("DECIMAL(%d,%d)", dt.getPrecision(), dt.getScale());
            case CHAR:
                org.apache.flink.cdc.common.types.CharType ct =
                        (org.apache.flink.cdc.common.types.CharType) dataType;
                return String.format("CHAR(%d)", ct.getLength());
            case VARCHAR:
                org.apache.flink.cdc.common.types.VarCharType vct =
                        (org.apache.flink.cdc.common.types.VarCharType) dataType;
                int len = vct.getLength();
                if (len <= 16383) {
                    return String.format("VARCHAR(%d)", len);
                } else {
                    return "LONGTEXT";
                }
            case DATE:              return "DATE";
            case TIME_WITHOUT_TIME_ZONE:
                org.apache.flink.cdc.common.types.TimeType tt =
                        (org.apache.flink.cdc.common.types.TimeType) dataType;
                return tt.getPrecision() > 0
                        ? String.format("TIME(%d)", tt.getPrecision()) : "TIME";
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                org.apache.flink.cdc.common.types.TimestampType tst =
                        (org.apache.flink.cdc.common.types.TimestampType) dataType;
                return tst.getPrecision() > 0
                        ? String.format("DATETIME(%d)", tst.getPrecision()) : "DATETIME";
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                org.apache.flink.cdc.common.types.LocalZonedTimestampType lzt =
                        (org.apache.flink.cdc.common.types.LocalZonedTimestampType) dataType;
                return lzt.getPrecision() > 0
                        ? String.format("TIMESTAMP(%d)", lzt.getPrecision()) : "TIMESTAMP";
            case BINARY:
            case VARBINARY:         return "BLOB";
            default:                return "TEXT";
        }
    }

    // -----------------------------------------------------------------------
    // JDBC execution
    // -----------------------------------------------------------------------

    private String resolveDb(String sourceDb) {
        return (sinkDatabase != null && !sinkDatabase.isEmpty()) ? sinkDatabase : sourceDb;
    }

    private void executeSql(SchemaChangeEvent event, String sql) throws SchemaEvolveException {
        LOG.debug("Executing DDL: {}", sql);
        try (Connection conn = DriverManager.getConnection(url, username, password);
             Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        } catch (SQLException e) {
            LOG.error("Failed to execute DDL: {}", sql, e);
            throw new SchemaEvolveException(event, "Failed to execute DDL: " + sql, e);
        }
    }
}
