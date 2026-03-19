package org.apache.flink.cdc.connectors.mysql.sink;

import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.common.sink.EventSinkProvider;
import org.apache.flink.cdc.common.sink.FlinkSinkProvider;
import org.apache.flink.cdc.common.sink.MetadataApplier;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.io.Serializable;

public class MySqlDataSink implements DataSink, Serializable {

    private static final long serialVersionUID = 1L;

    private final String url;
    private final String username;
    private final String password;
    private final String sinkDatabase;
    private final int bufferMaxRows;
    private final long flushIntervalMs;

    public MySqlDataSink(String url, String username, String password,
                         String sinkDatabase, int bufferMaxRows, long flushIntervalMs) {
        this.url = url;
        this.username = username;
        this.password = password;
        this.sinkDatabase = sinkDatabase;
        this.bufferMaxRows = bufferMaxRows;
        this.flushIntervalMs = flushIntervalMs;
    }

    @Override
    public EventSinkProvider getEventSinkProvider() {
        return FlinkSinkProvider.of(new Sink<Event>() {
            @Override
            public SinkWriter<Event> createWriter(InitContext context) throws IOException {
                return new MySqlEventWriter(url, username, password, sinkDatabase, bufferMaxRows, flushIntervalMs);
            }
        });
    }

    @Override
    public MetadataApplier getMetadataApplier() {
        return new MySqlMetadataApplier(url, username, password, sinkDatabase);
    }
}
