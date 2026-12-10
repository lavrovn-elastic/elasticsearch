/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

class ClickHouseHttpClient implements Closeable {

    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    static final Duration RESPONSE_TIMEOUT = Duration.ofMinutes(5);
    static final int MAX_ERROR_BYTES = 4096;

    private final ClickHouseConnection connection;
    private final HttpClient httpClient;

    ClickHouseHttpClient(ClickHouseConnection connection) {
        this.connection = connection;
        this.httpClient = HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    InputStream query(String sql) throws IOException {
        HttpRequest.Builder request = HttpRequest.newBuilder(connection.url())
            .timeout(RESPONSE_TIMEOUT)
            .header("Content-Type", "text/plain; charset=UTF-8")
            .header("X-ClickHouse-User", connection.username())
            .POST(HttpRequest.BodyPublishers.ofString(sql, StandardCharsets.UTF_8));
        if (connection.password() != null) {
            request.header("X-ClickHouse-Key", connection.password());
        }
        HttpResponse<InputStream> response;
        try {
            response = httpClient.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while querying ClickHouse at [" + connection.url() + "]", e);
        }
        if (response.statusCode() != 200) {
            String message;
            try (InputStream body = response.body()) {
                message = new String(body.readNBytes(MAX_ERROR_BYTES), StandardCharsets.UTF_8).trim();
            }
            throw failure(response.statusCode(), message);
        }
        return response.body();
    }

    List<Map<String, Object>> describe(String qualifiedTable) throws IOException {
        List<Map<String, Object>> columns = new ArrayList<>();
        try (
            BufferedReader reader = new BufferedReader(
                new InputStreamReader(query(ClickHouseSql.describe(qualifiedTable)), StandardCharsets.UTF_8)
            )
        ) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank() == false) {
                    columns.add(XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false));
                }
            }
        }
        return columns;
    }

    void ping() throws IOException {
        try (InputStream body = query(ClickHouseSql.ping())) {
            body.readAllBytes();
        }
    }

    @Override
    public void close() {
        httpClient.close();
    }

    private RuntimeException failure(int status, String message) {
        String reason = "ClickHouse at [" + connection.url() + "] answered [" + status + "]" + (message.isEmpty() ? "" : ": " + message);
        return status >= 400 && status < 500 ? new IllegalArgumentException(reason) : new IllegalStateException(reason);
    }
}
