/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.QueryRequest;
import org.elasticsearch.xpack.esql.datasources.spi.ResultCursor;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.Split;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.containsString;

@SuppressForbidden(reason = "use a http server")
public class ClickHouseFakeServerTests extends ESTestCase {

    private static final String DESCRIBE_EVENTS = """
        {"name":"event_time","type":"DateTime","default_type":""}
        {"name":"level","type":"LowCardinality(String)","default_type":""}
        {"name":"bytes","type":"UInt64","default_type":""}
        {"name":"input_only","type":"String","default_type":"EPHEMERAL"}
        """;

    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final List<String> users = new CopyOnWriteArrayList<>();
    private final List<String> keys = new CopyOnWriteArrayList<>();
    private volatile String describeBody = DESCRIBE_EVENTS;
    private volatile int status = 200;

    private HttpServer server;
    private BlockFactory blockFactory;

    @Before
    public void startServer() throws IOException {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        server = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext("/", this::handle);
        server.start();
    }

    @After
    public void stopServer() {
        server.stop(0);
        blockFactory.arrowAllocator().close();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String sql = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        queries.add(sql);
        users.add(exchange.getRequestHeaders().getFirst("X-ClickHouse-User"));
        keys.add(String.valueOf(exchange.getRequestHeaders().getFirst("X-ClickHouse-Key")));
        byte[] body;
        if (status != 200) {
            body = "Code: 516. DB::Exception: esql_reader: Authentication failed".getBytes(StandardCharsets.UTF_8);
        } else if (sql.startsWith("DESCRIBE")) {
            body = describeBody.getBytes(StandardCharsets.UTF_8);
        } else if (sql.startsWith("SELECT 1 FORMAT")) {
            body = "1\n".getBytes(StandardCharsets.UTF_8);
        } else {
            body = arrowEvents();
        }
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private byte[] arrowEvents() throws IOException {
        Schema schema = new Schema(
            List.of(
                new Field("@timestamp", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC")), null),
                new Field("level", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)
            )
        );
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (
            BufferAllocator allocator = blockFactory.arrowAllocator().newChildAllocator("fake", 0, Long.MAX_VALUE);
            VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
            ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)
        ) {
            writer.start();
            root.allocateNew();
            TimeStampMilliTZVector timestamps = (TimeStampMilliTZVector) root.getVector("@timestamp");
            VarCharVector levels = (VarCharVector) root.getVector("level");
            timestamps.setSafe(0, 1_700_000_000_000L);
            timestamps.setSafe(1, 1_700_000_001_000L);
            levels.setSafe(0, "ERROR".getBytes(StandardCharsets.UTF_8));
            levels.setSafe(1, "INFO".getBytes(StandardCharsets.UTF_8));
            root.setRowCount(2);
            writer.writeBatch();
            writer.end();
        }
        return out.toByteArray();
    }

    private Map<String, Object> config(Map<String, Object> datasetSettings) {
        Map<String, Object> config = new HashMap<>(datasetSettings);
        config.put(
            ExternalSourceResolver.DATASOURCE_CONFIG_KEY,
            Map.of(
                "url",
                "http://127.0.0.1:" + server.getAddress().getPort(),
                "username",
                "esql_reader",
                "password",
                "s3cret",
                "database",
                "logs"
            )
        );
        return config;
    }

    private static Map<String, String> names(List<Attribute> attributes) {
        Map<String, String> names = new HashMap<>();
        attributes.forEach(attribute -> names.put(attribute.name(), attribute.dataType().typeName()));
        return names;
    }

    public void testResolvesColumnsAndRenamesTheTimestampColumn() {
        ClickHouseConnectorFactory factory = new ClickHouseConnectorFactory();
        Map<String, Object> config = config(Map.of("timestamp_column", "event_time"));
        factory.validateConfig("clickhouse://events", config);

        SourceMetadata metadata = factory.resolveMetadata("clickhouse://events", config);

        assertEquals(List.of("DESCRIBE TABLE `logs`.`events` FORMAT JSONEachRow"), queries);
        assertEquals(List.of("esql_reader"), users);
        assertEquals(List.of("s3cret"), keys);
        assertEquals(
            Map.of("@timestamp", DataType.DATETIME.typeName(), "level", DataType.KEYWORD.typeName(), "bytes", DataType.DOUBLE.typeName()),
            names(metadata.schema())
        );
        assertEquals(Map.of("@timestamp", "event_time"), metadata.config().get(ClickHouseConnectorFactory.COLUMN_NAMES_KEY));
    }

    public void testWithoutTimestampColumnKeepsNames() {
        SourceMetadata metadata = new ClickHouseConnectorFactory().resolveMetadata("clickhouse://events", config(Map.of()));
        assertEquals(List.of("event_time", "level", "bytes"), metadata.schema().stream().map(Attribute::name).toList());
    }

    public void testReadsTheRenamedColumnBackUnderItsClickHouseName() throws IOException {
        ClickHouseConnectorFactory factory = new ClickHouseConnectorFactory();
        Map<String, Object> config = config(Map.of("timestamp_column", "event_time"));
        SourceMetadata metadata = factory.resolveMetadata("clickhouse://events", config);
        Map<String, Object> planConfig = new HashMap<>(config);
        planConfig.putAll(metadata.config());
        List<Attribute> projected = metadata.schema().stream().filter(a -> a.name().equals("bytes") == false).toList();
        QueryRequest request = new QueryRequest("clickhouse://events", List.of(), projected, planConfig, 1000, 10, blockFactory);

        try (Connector connector = factory.open(planConfig); ResultCursor cursor = connector.execute(request, Split.SINGLE)) {
            Page page = cursor.next();
            try {
                assertEquals(2, page.getPositionCount());
                LongBlock timestamps = page.getBlock(0);
                BytesRefBlock levels = page.getBlock(1);
                assertEquals(1_700_000_000_000L, timestamps.getLong(0));
                assertEquals(new BytesRef("INFO"), levels.getBytesRef(1, new BytesRef()));
            } finally {
                page.releaseBlocks();
            }
            assertFalse(cursor.hasNext());
        }
        assertEquals(
            "SELECT toDateTime64(`event_time`, 3, 'UTC') AS `@timestamp`, CAST(`level` AS Nullable(String)) AS `level` "
                + "FROM `logs`.`events` LIMIT 10 FORMAT ArrowStream",
            queries.get(queries.size() - 1)
        );
    }

    public void testMissingTimestampColumnFails() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ClickHouseConnectorFactory().resolveMetadata("clickhouse://events", config(Map.of("timestamp_column", "ts")))
        );
        assertThat(e.getMessage(), containsString("has no column [ts]"));
    }

    public void testNonDateTimestampColumnFails() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ClickHouseConnectorFactory().resolveMetadata("clickhouse://events", config(Map.of("timestamp_column", "level")))
        );
        assertThat(e.getMessage(), containsString("must be a Date, DateTime or DateTime64 column"));
    }

    public void testTimestampColumnClashingWithAnExistingOneFails() {
        describeBody = DESCRIBE_EVENTS + "{\"name\":\"@timestamp\",\"type\":\"DateTime64(3)\",\"default_type\":\"\"}\n";
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ClickHouseConnectorFactory().resolveMetadata("clickhouse://events", config(Map.of("timestamp_column", "event_time")))
        );
        assertThat(e.getMessage(), containsString("already has a [@timestamp] column"));
    }

    public void testTestConnectionPings() throws IOException {
        Map<String, Object> settings = new HashMap<>();
        settings.put("url", "http://127.0.0.1:" + server.getAddress().getPort());
        new ClickHouseConnectorFactory().testConnection(settings);
        assertEquals(List.of("SELECT 1 FORMAT TabSeparated"), queries);
        assertEquals(List.of("default"), users);
    }

    public void testRejectedCredentialsFailWithTheServersMessage() {
        status = 403;
        Map<String, Object> settings = Map.of("url", "http://127.0.0.1:" + server.getAddress().getPort());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new ClickHouseConnectorFactory().testConnection(settings)
        );
        assertThat(e.getMessage(), containsString("answered [403]: Code: 516. DB::Exception: esql_reader: Authentication failed"));
    }
}
