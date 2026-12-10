/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.util.List;

final class ClickHouseSql {

    static final String ROW_MARKER_ALIAS = "_esql_row";

    private ClickHouseSql() {}

    static String quoteIdentifier(String identifier) {
        return "`" + identifier.replace("\\", "\\\\").replace("`", "\\`") + "`";
    }

    static String describe(String qualifiedTable) {
        return "DESCRIBE TABLE " + qualifiedTable + " FORMAT JSONEachRow";
    }

    record Column(String name, String alias, String type) {}

    static String select(String qualifiedTable, List<Column> columns, int rowLimit) {
        StringBuilder sql = new StringBuilder("SELECT ");
        if (columns.isEmpty()) {
            sql.append("1 AS ").append(quoteIdentifier(ROW_MARKER_ALIAS));
        } else {
            boolean first = true;
            for (Column column : columns) {
                if (first == false) {
                    sql.append(", ");
                }
                first = false;
                sql.append(ClickHouseTypeMapping.forType(column.type()).expression(quoteIdentifier(column.name())))
                    .append(" AS ")
                    .append(quoteIdentifier(column.alias()));
            }
        }
        sql.append(" FROM ").append(qualifiedTable);
        if (rowLimit != FormatReader.NO_LIMIT) {
            sql.append(" LIMIT ").append(Math.max(rowLimit, 0));
        }
        return sql.append(" FORMAT ArrowStream").toString();
    }

    static String ping() {
        return "SELECT 1 FORMAT TabSeparated";
    }
}
