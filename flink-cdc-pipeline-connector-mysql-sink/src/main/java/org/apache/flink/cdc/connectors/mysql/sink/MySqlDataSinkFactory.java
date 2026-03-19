package org.apache.flink.cdc.connectors.mysql.sink;

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.sink.DataSink;

import java.util.HashSet;
import java.util.Set;

public class MySqlDataSinkFactory implements DataSinkFactory {

    public static final String IDENTIFIER = "mysql-jdbc";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public DataSink createDataSink(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();

        String url         = context.getFactoryConfiguration().get(MySqlDataSinkOptions.URL);
        String username    = context.getFactoryConfiguration().get(MySqlDataSinkOptions.USERNAME);
        String password    = context.getFactoryConfiguration().get(MySqlDataSinkOptions.PASSWORD);
        String sinkDb      = context.getFactoryConfiguration().getOptional(MySqlDataSinkOptions.SINK_DATABASE).orElse(null);
        int    maxRows     = context.getFactoryConfiguration().get(MySqlDataSinkOptions.BUFFER_FLUSH_MAX_ROWS);
        long   interval    = context.getFactoryConfiguration().get(MySqlDataSinkOptions.BUFFER_FLUSH_INTERVAL_MS);

        return new MySqlDataSink(url, username, password, sinkDb, maxRows, interval);
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> required = new HashSet<>();
        required.add(MySqlDataSinkOptions.URL);
        required.add(MySqlDataSinkOptions.USERNAME);
        required.add(MySqlDataSinkOptions.PASSWORD);
        return required;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> optional = new HashSet<>();
        optional.add(MySqlDataSinkOptions.SINK_DATABASE);
        optional.add(MySqlDataSinkOptions.BUFFER_FLUSH_MAX_ROWS);
        optional.add(MySqlDataSinkOptions.BUFFER_FLUSH_INTERVAL_MS);
        return optional;
    }
}
