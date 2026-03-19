package org.apache.flink.cdc.connectors.mysql.sink;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

public class MySqlDataSinkOptions {

    public static final ConfigOption<String> URL =
            ConfigOptions.key("url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("JDBC URL of the target MySQL.");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("MySQL username.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("MySQL password.");

    public static final ConfigOption<String> SINK_DATABASE =
            ConfigOptions.key("sink-database")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Target database name. All tables will be written into this database.");

    public static final ConfigOption<Integer> BUFFER_FLUSH_MAX_ROWS =
            ConfigOptions.key("sink.buffer-flush.max-rows")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Max rows to buffer before flush.");

    public static final ConfigOption<Long> BUFFER_FLUSH_INTERVAL_MS =
            ConfigOptions.key("sink.buffer-flush.interval")
                    .longType()
                    .defaultValue(2000L)
                    .withDescription("Flush interval in milliseconds.");

    private MySqlDataSinkOptions() {}
}
