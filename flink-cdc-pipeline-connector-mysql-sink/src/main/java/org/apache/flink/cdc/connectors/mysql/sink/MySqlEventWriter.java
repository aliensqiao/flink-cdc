package org.apache.flink.cdc.connectors.mysql.sink;

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeRoot;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import org.apache.flink.cdc.common.data.RecordData;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Writes CDC data events into target MySQL via JDBC. */
public class MySqlEventWriter implements SinkWriter<Event> {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlEventWriter.class);

    private final String url;
    private final String username;
    private final String password;
    private final int bufferMaxRows;
    private final long flushIntervalMs;
    private final String sinkDatabase;

    // tableId -> Schema (updated on schema change events)
    private final Map<TableId, Schema> schemaMap = new HashMap<>();

    // buffered events
    private final List<DataChangeEvent> buffer = new ArrayList<>();
    private long lastFlushTime = System.currentTimeMillis();

    private Connection connection;

    public MySqlEventWriter(String url, String username, String password, String sinkDatabase,
                            int bufferMaxRows, long flushIntervalMs) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.bufferMaxRows = bufferMaxRows;
        this.flushIntervalMs = flushIntervalMs;
        this.sinkDatabase = sinkDatabase;
    }

    private Connection getConnection() throws SQLException {
        if (connection == null || connection.isClosed()) {
            connection = DriverManager.getConnection(url, username, password);
            connection.createStatement().execute("SET SESSION sql_mode='NO_ENGINE_SUBSTITUTION'");
            connection.setAutoCommit(false);
        }
        return connection;
    }

    @Override
    public void write(Event event, Context context) throws IOException, InterruptedException {
        if (event instanceof SchemaChangeEvent) {
            // flush before applying schema change
            flush();
            SchemaChangeEvent sce = (SchemaChangeEvent) event;
            if (sce instanceof org.apache.flink.cdc.common.event.CreateTableEvent) {
                org.apache.flink.cdc.common.event.CreateTableEvent cte =
                        (org.apache.flink.cdc.common.event.CreateTableEvent) sce;
                schemaMap.put(cte.tableId(), cte.getSchema());
            } else if (sce instanceof org.apache.flink.cdc.common.event.AddColumnEvent) {
                org.apache.flink.cdc.common.event.AddColumnEvent ace =
                        (org.apache.flink.cdc.common.event.AddColumnEvent) sce;
                Schema old = schemaMap.get(ace.tableId());
                if (old != null) {
                    Schema.Builder builder = Schema.newBuilder();
                    old.getColumns().forEach(col -> builder.physicalColumn(
                            col.getName(), col.getType(), col.getComment()));
                    ace.getAddedColumns().forEach(cwp -> {
                        Column col = cwp.getAddColumn();
                        builder.physicalColumn(col.getName(), col.getType(), col.getComment());
                    });
                    old.primaryKeys().forEach(builder::primaryKey);
                    schemaMap.put(ace.tableId(), builder.build());
                }
            }
            return;
        }

        if (event instanceof DataChangeEvent) {
            buffer.add((DataChangeEvent) event);
            if (buffer.size() >= bufferMaxRows
                    || System.currentTimeMillis() - lastFlushTime >= flushIntervalMs) {
                flush();
            }
        }
    }

    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {
        flush();
    }

    private void flush() throws IOException {
        if (buffer.isEmpty()) {
            return;
        }
        try {
            Connection conn = getConnection();
            for (DataChangeEvent event : buffer) {
                writeEvent(conn, event);
            }
            conn.commit();
            buffer.clear();
            lastFlushTime = System.currentTimeMillis();
        } catch (SQLException e) {
            try {
                if (connection != null) connection.rollback();
            } catch (SQLException ignore) {}
            throw new IOException("Failed to flush MySQL events", e);
        }
    }

    private void writeEvent(Connection conn, DataChangeEvent event) throws SQLException {
        TableId tableId = event.tableId();
        Schema schema = schemaMap.get(tableId);
        if (schema == null) {
            LOG.warn("No schema found for table {}, skipping event", tableId);
            return;
        }

        OperationType op = event.op();
        String db = (sinkDatabase != null && !sinkDatabase.isEmpty()) ? sinkDatabase : tableId.getSchemaName();
        String table = tableId.getTableName();
        List<Column> columns = schema.getColumns();
        List<String> pkNames = schema.primaryKeys();

        switch (op) {
            case INSERT:
                executeInsert(conn, db, table, columns, event.after());
                break;
            case UPDATE:
                executeUpsert(conn, db, table, columns, pkNames, event.after());
                break;
            case DELETE:
                executeDelete(conn, db, table, pkNames, event.before(), columns);
                break;
            case REPLACE:
                executeUpsert(conn, db, table, columns, pkNames, event.after());
                break;
            default:
                LOG.warn("Unsupported operation type: {}", op);
        }
    }

    private void executeInsert(Connection conn, String db, String table,
                               List<Column> columns, RecordData record) throws SQLException {
        String colNames = columns.stream()
                .map(c -> "`" + c.getName() + "`")
                .collect(Collectors.joining(", "));
        String placeholders = columns.stream().map(c -> "?").collect(Collectors.joining(", "));
        String sql = String.format(
                "INSERT INTO `%s`.`%s` (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
                db, table, colNames, placeholders,
                columns.stream()
                        .map(c -> "`" + c.getName() + "`=VALUES(`" + c.getName() + "`)")
                        .collect(Collectors.joining(", ")));

        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            setParameters(ps, columns, record);
            ps.executeUpdate();
        }
    }

    private void executeUpsert(Connection conn, String db, String table,
                               List<Column> columns, List<String> pkNames,
                               RecordData record) throws SQLException {
        executeInsert(conn, db, table, columns, record);
    }

    private void executeDelete(Connection conn, String db, String table,
                               List<String> pkNames, RecordData record,
                               List<Column> columns) throws SQLException {
        if (pkNames.isEmpty()) {
            LOG.warn("No primary key for table {}.{}, skipping DELETE", db, table);
            return;
        }
        String where = pkNames.stream()
                .map(pk -> "`" + pk + "`=?")
                .collect(Collectors.joining(" AND "));
        String sql = String.format("DELETE FROM `%s`.`%s` WHERE %s", db, table, where);

        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int idx = 1;
            for (String pk : pkNames) {
                int colIdx = getColumnIndex(columns, pk);
                if (colIdx >= 0) {
                    ps.setObject(idx++, getFieldValue(record, colIdx, columns.get(colIdx).getType()));
                }
            }
            ps.executeUpdate();
        }
    }

    private void setParameters(PreparedStatement ps, List<Column> columns, RecordData record)
            throws SQLException {
        for (int i = 0; i < columns.size(); i++) {
            Object value = getFieldValue(record, i, columns.get(i).getType());
            ps.setObject(i + 1, value);
        }
    }

    private Object getFieldValue(RecordData record, int pos, DataType type) {
        if (record == null || record.isNullAt(pos)) {
            return null;
        }
        DataTypeRoot root = type.getTypeRoot();
        switch (root) {
            case BOOLEAN:   return record.getBoolean(pos);
            case TINYINT:   return record.getByte(pos);
            case SMALLINT:  return record.getShort(pos);
            case INTEGER:   return record.getInt(pos);
            case BIGINT:    return record.getLong(pos);
            case FLOAT:     return record.getFloat(pos);
            case DOUBLE:    return record.getDouble(pos);
            case DECIMAL: {
                org.apache.flink.cdc.common.types.DecimalType dt =
                        (org.apache.flink.cdc.common.types.DecimalType) type;
                org.apache.flink.cdc.common.data.DecimalData dd =
                        record.getDecimal(pos, dt.getPrecision(), dt.getScale());
                return dd == null ? null : dd.toBigDecimal();
            }
            case CHAR:
            case VARCHAR:
                org.apache.flink.cdc.common.data.StringData sd = record.getString(pos);
                return sd == null ? null : sd.toString();
            case DATE:
                // days since epoch -> java.sql.Date
                int days = record.getInt(pos);
                return java.sql.Date.valueOf(java.time.LocalDate.ofEpochDay(days));
            case TIME_WITHOUT_TIME_ZONE:
                int millis = record.getInt(pos);
                return java.sql.Time.valueOf(java.time.LocalTime.ofNanoOfDay((long) millis * 1_000_000L));
            case TIMESTAMP_WITHOUT_TIME_ZONE: {
                org.apache.flink.cdc.common.types.TimestampType tst =
                        (org.apache.flink.cdc.common.types.TimestampType) type;
                org.apache.flink.cdc.common.data.TimestampData td =
                        record.getTimestamp(pos, tst.getPrecision());
                return td == null ? null : td.toTimestamp();
            }
	    case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                org.apache.flink.cdc.common.types.LocalZonedTimestampType lzt =
                        (org.apache.flink.cdc.common.types.LocalZonedTimestampType) type;
                org.apache.flink.cdc.common.data.LocalZonedTimestampData td =
                        record.getLocalZonedTimestampData(pos, lzt.getPrecision());
                return td == null ? null : new java.sql.Timestamp(td.getEpochMillisecond());
            }
            case BINARY:
            case VARBINARY:
                return record.getBinary(pos);
            default:
                org.apache.flink.cdc.common.data.StringData s = record.getString(pos);
                return s == null ? null : s.toString();
        }
    }

    private int getColumnIndex(List<Column> columns, String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).getName().equals(name)) return i;
        }
        return -1;
    }

    @Override
    public void close() throws Exception {
        flush();
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }
}
