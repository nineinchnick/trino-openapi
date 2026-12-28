/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package pl.net.was;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Splitter;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNullElse;
import static org.assertj.core.api.Assertions.assertThat;

@Execution(ExecutionMode.SAME_THREAD)
class TestOpenApiTopN
        extends AbstractTestQueryFramework
{
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String SPEC =
            """
            openapi: 3.0.3
            info:
              title: TopN test API
              version: '1.0'
            paths:
              /single_param:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    sortValues:
                      price:
                        ascendingValue: price
                        descendingValue: -price
                      rank:
                        descendingValue: -rank
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name, price, rank]
                              properties:
                                name:
                                  type: string
                                price:
                                  type: integer
                                rank:
                                  type: integer
              /multi_param:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    sortSeparator: ","
                    sortValues:
                      price:
                        ascendingValue: price
                        descendingValue: -price
                      name:
                        ascendingValue: name
                        descendingValue: -name
                        binaryOrder: true
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name, price]
                              properties:
                                name:
                                  type: string
                                price:
                                  type: integer
              /array_sort:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      explode: true
                      schema:
                        type: array
                        items:
                          type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    sortValues:
                      price:
                        ascendingValue: price
                        descendingValue: -price
                      name:
                        ascendingValue: name
                        descendingValue: -name
                        binaryOrder: true
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name, price]
                              properties:
                                name:
                                  type: string
                                price:
                                  type: integer
              /nullable_last:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    nullsOrder: last
                    sortValues:
                      tax:
                        ascendingValue: tax
                        descendingValue: -tax
                      bonus:
                        ascendingValue: bonus
                        descendingValue: -bonus
                        nullsOrder: first
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name]
                              properties:
                                name:
                                  type: string
                                tax:
                                  type: integer
                                bonus:
                                  type: integer
              /nullable_smallest:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    nullsOrder: smallest
                    sortValues:
                      tax:
                        ascendingValue: tax
                        descendingValue: -tax
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name]
                              properties:
                                name:
                                  type: string
                                tax:
                                  type: integer
              /nullable_largest:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    nullsOrder: largest
                    sortValues:
                      tax:
                        ascendingValue: tax
                        descendingValue: -tax
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [name]
                              properties:
                                name:
                                  type: string
                                tax:
                                  type: integer
              /boolean_dir:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort[field]
                      in: query
                      schema:
                        type: string
                    - name: sort[asc]
                      in: query
                      schema:
                        type: boolean
                  x-trino:
                    pageParam: page
                    sortParam: sort[field]
                    directionParam: sort[asc]
                    ascendingValue: "true"
                    descendingValue: "false"
                    nullsOrder: last
                    sortValues:
                      attributes.created_at: created_at
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              properties:
                                id:
                                  type: string
                                attributes:
                                  type: object
                                  properties:
                                    created_at:
                                      type: string
                                      format: date-time
                                    service:
                                      type: string
              /nested_events:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    nullsOrder: last
                    sortValues:
                      attributes.timestamp:
                        ascendingValue: timestamp
                        descendingValue: -timestamp
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              properties:
                                id:
                                  type: string
                                attributes:
                                  type: object
                                  properties:
                                    timestamp:
                                      type: string
                                      format: date-time
                                    service:
                                      type: string
              /deep_nested_events:
                get:
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: sort
                      in: query
                      schema:
                        type: string
                  x-trino:
                    pageParam: page
                    sortParam: sort
                    nullsOrder: last
                    sortValues:
                      wrapper.attributes.timestamp:
                        ascendingValue: timestamp
                        descendingValue: -timestamp
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              properties:
                                id:
                                  type: string
                                wrapper:
                                  type: object
                                  properties:
                                    attributes:
                                      type: object
                                      properties:
                                        timestamp:
                                          type: string
                                          format: date-time
            """;

    private static final List<Map<String, Object>> ITEMS = List.of(
            Map.of("name", "c", "price", 20, "rank", 2),
            Map.of("name", "a", "price", 20, "rank", 1),
            Map.of("name", "b", "price", 10, "rank", 3));

    private static final List<Map<String, Object>> NULLABLE_ITEMS = List.of(
            nullableItem("n", null, null),
            nullableItem("low", 5, 5),
            nullableItem("high", 30, 30));

    private static final List<Map<String, Object>> NESTED_EVENTS = List.of(
            Map.of("id", "e2", "attributes", Map.of("timestamp", "2025-01-02T00:00:00Z", "created_at", "2025-01-02T00:00:00Z", "service", "web")),
            Map.of("id", "e1", "attributes", Map.of("timestamp", "2025-01-01T00:00:00Z", "created_at", "2025-01-01T00:00:00Z", "service", "api")),
            Map.of("id", "e3", "attributes", Map.of("timestamp", "2025-01-03T00:00:00Z", "created_at", "2025-01-03T00:00:00Z", "service", "web")));

    private HttpServer server;
    private final List<String> recordedRequests = new CopyOnWriteArrayList<>();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handleRequest);
        server.start();

        Path specFile = Files.createTempFile("topn-spec-", ".yaml");
        Files.writeString(specFile, SPEC, UTF_8);
        closeAfterClass(() -> {
            server.stop(0);
            Files.deleteIfExists(specFile);
        });

        String baseUri = "http://127.0.0.1:" + server.getAddress().getPort();
        return OpenApiQueryRunner.createQueryRunner(Map.of(
                "topn", Map.of(
                        "spec-location", specFile.toString(),
                        "base-uri", baseUri,
                        "table-statistics.probe-enabled", "false"),
                "datadog", Map.of(
                        "spec-location", Path.of("specs/datadog.yaml").toAbsolutePath().toString(),
                        "base-uri", baseUri,
                        "authentication.api-keys", "DD-API-KEY=test,DD-APPLICATION-KEY=test",
                        "authentication.allow-insecure-http", "true",
                        "table-statistics.probe-enabled", "false")));
    }

    @Test
    void testSingleParamSorting()
    {
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.single_param ORDER BY price ASC LIMIT 1", "VALUES 'b'");
        assertSingleRequest("/single_param", Map.of("page", List.of("1"), "sort", List.of("price")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.single_param ORDER BY price DESC LIMIT 1", "VALUES 'c'");
        assertSingleRequest("/single_param", Map.of("page", List.of("1"), "sort", List.of("-price")));

        // rank only declares descendingValue, so DESC pushes down while ASC reads all pages
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.single_param ORDER BY rank DESC LIMIT 1", "VALUES 'b'");
        assertSingleRequest("/single_param", Map.of("page", List.of("1"), "sort", List.of("-rank")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.single_param ORDER BY rank ASC LIMIT 1", "VALUES 'a'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));

        // single_param has no sortSeparator, so multi-column ORDER BY reads all pages
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.single_param ORDER BY price DESC, rank ASC LIMIT 1", "VALUES 'a'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));
    }

    @Test
    void testMultiColumnWithSeparator()
    {
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.multi_param ORDER BY price DESC, name ASC LIMIT 1", "VALUES 'a'");
        assertSingleRequest("/multi_param", Map.of("page", List.of("1"), "sort", List.of("-price,name")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.multi_param ORDER BY price DESC, name DESC LIMIT 1", "VALUES 'c'");
        assertSingleRequest("/multi_param", Map.of("page", List.of("1"), "sort", List.of("-price,-name")));

        String explain = (String) computeScalar("EXPLAIN SELECT name FROM topn.default.multi_param ORDER BY price DESC, name ASC LIMIT 1");
        assertThat(explain).contains("sortOrder=price DESC NULLS LAST, name ASC NULLS LAST limit=1");
    }

    @Test
    void testMultiColumnWithArraySortParam()
    {
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.array_sort ORDER BY price DESC, name ASC LIMIT 1", "VALUES 'a'");
        assertSingleRequest("/array_sort", Map.of("page", List.of("1"), "sort", List.of("-price", "name")));
    }

    @Test
    void testNullableNullsOrderLastAndFieldOverride()
    {
        // nullsOrder: last matches Trino default NULLS LAST for both ASC and DESC
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_last ORDER BY tax ASC NULLS LAST LIMIT 1", "VALUES 'low'");
        assertSingleRequest("/nullable_last", Map.of("page", List.of("1"), "sort", List.of("tax")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_last ORDER BY tax DESC NULLS LAST LIMIT 1", "VALUES 'high'");
        assertSingleRequest("/nullable_last", Map.of("page", List.of("1"), "sort", List.of("-tax")));

        // NULLS FIRST does not match nullsOrder: last, so all pages are read
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_last ORDER BY tax ASC NULLS FIRST LIMIT 1", "VALUES 'n'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));

        // bonus overrides nullsOrder to first
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_last ORDER BY bonus ASC NULLS FIRST LIMIT 1", "VALUES 'n'");
        assertSingleRequest("/nullable_last", Map.of("page", List.of("1"), "sort", List.of("bonus")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_last ORDER BY bonus ASC NULLS LAST LIMIT 1", "VALUES 'low'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));
    }

    @Test
    void testNullableNullsOrderSmallestAndLargest()
    {
        // smallest: NULLS FIRST for ASC, NULLS LAST for DESC
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_smallest ORDER BY tax ASC NULLS FIRST LIMIT 1", "VALUES 'n'");
        assertSingleRequest("/nullable_smallest", Map.of("page", List.of("1"), "sort", List.of("tax")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_smallest ORDER BY tax DESC NULLS LAST LIMIT 1", "VALUES 'high'");
        assertSingleRequest("/nullable_smallest", Map.of("page", List.of("1"), "sort", List.of("-tax")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_smallest ORDER BY tax ASC NULLS LAST LIMIT 1", "VALUES 'low'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));

        // largest: NULLS LAST for ASC, NULLS FIRST for DESC
        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_largest ORDER BY tax ASC NULLS LAST LIMIT 1", "VALUES 'low'");
        assertSingleRequest("/nullable_largest", Map.of("page", List.of("1"), "sort", List.of("tax")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_largest ORDER BY tax DESC NULLS FIRST LIMIT 1", "VALUES 'n'");
        assertSingleRequest("/nullable_largest", Map.of("page", List.of("1"), "sort", List.of("-tax")));

        recordedRequests.clear();
        assertQuery("SELECT name FROM topn.default.nullable_largest ORDER BY tax DESC NULLS LAST LIMIT 1", "VALUES 'high'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));
    }

    @Test
    void testNestedRowFieldAndBooleanDirectionParam()
    {
        recordedRequests.clear();
        assertQuery("SELECT id FROM topn.default.nested_events ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/nested_events", Map.of("page", List.of("1"), "sort", List.of("-timestamp")));

        recordedRequests.clear();
        MaterializedResult allCols = computeActual("SELECT id, attributes.service FROM topn.default.nested_events ORDER BY attributes.timestamp ASC LIMIT 1");
        assertThat(allCols.getMaterializedRows()).hasSize(1);
        assertThat(allCols.getMaterializedRows().getFirst().getField(0)).isEqualTo("e1");
        assertThat(allCols.getMaterializedRows().getFirst().getField(1)).isEqualTo("api");
        assertSingleRequest("/nested_events", Map.of("page", List.of("1"), "sort", List.of("timestamp")));

        // residual filter on nested field prevents TopN pushdown
        recordedRequests.clear();
        assertQuery("SELECT id FROM topn.default.nested_events WHERE attributes.service = 'api' ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES 'e1'");
        assertThat(recordedRequests).hasSize(4);
        assertThat(recordedRequests).allSatisfy(request -> assertThat(request).doesNotContain("sort="));

        // boolean directionParam (like Datadog /api/v2/cases)
        recordedRequests.clear();
        assertQuery("SELECT id FROM topn.default.boolean_dir ORDER BY attributes.created_at DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/boolean_dir", Map.of("page", List.of("1"), "sort[field]", List.of("created_at"), "sort[asc]", List.of("false")));

        recordedRequests.clear();
        assertQuery("SELECT id FROM topn.default.boolean_dir ORDER BY attributes.created_at ASC LIMIT 1", "VALUES 'e1'");
        assertSingleRequest("/boolean_dir", Map.of("page", List.of("1"), "sort[field]", List.of("created_at"), "sort[asc]", List.of("true")));

        // 2-level nested ROW dereference
        recordedRequests.clear();
        assertQuery("SELECT id FROM topn.default.deep_nested_events ORDER BY wrapper.attributes.timestamp DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/deep_nested_events", Map.of("page", List.of("1"), "sort", List.of("-timestamp")));
    }

    @Test
    void testDatadogSpecTopNPushdown()
    {
        recordedRequests.clear();
        assertQuery("SELECT id, attributes.service FROM datadog.default.api_v2_logs_events ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES ('e3', 'web')");
        assertSingleRequest("/api/v2/logs/events", Map.of("sort", List.of("-timestamp")));

        recordedRequests.clear();
        MaterializedResult starResult = computeActual("SELECT * FROM datadog.default.api_v2_logs_events ORDER BY attributes.timestamp ASC LIMIT 1");
        assertThat(starResult.getMaterializedRows()).hasSize(1);
        assertSingleRequest("/api/v2/logs/events", Map.of("sort", List.of("timestamp")));

        recordedRequests.clear();
        assertQuery("SELECT id FROM datadog.default.api_v2_audit_events ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/api/v2/audit/events", Map.of("sort", List.of("-timestamp")));

        recordedRequests.clear();
        assertQuery("SELECT id FROM datadog.default.api_v2_events ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/api/v2/events", Map.of("sort", List.of("-timestamp")));

        recordedRequests.clear();
        assertQuery("SELECT id FROM datadog.default.api_v2_rum_events ORDER BY attributes.timestamp DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/api/v2/rum/events", Map.of("sort", List.of("-timestamp")));

        recordedRequests.clear();
        assertQuery("SELECT id FROM datadog.default.api_v2_cases ORDER BY attributes.created_at DESC LIMIT 1", "VALUES 'e3'");
        assertSingleRequest("/api/v2/cases", Map.of("page[number]", List.of("1"), "sort[field]", List.of("created_at"), "sort[asc]", List.of("false")));
    }

    private void assertSingleRequest(String expectedPath, Map<String, List<String>> expectedParams)
    {
        assertThat(recordedRequests).hasSize(1);
        String request = recordedRequests.getFirst();
        int queryIndex = request.indexOf('?');
        String actualPath = queryIndex >= 0 ? request.substring(0, queryIndex) : request;
        String rawQuery = queryIndex >= 0 ? request.substring(queryIndex + 1) : null;
        assertThat(actualPath).isEqualTo(expectedPath);
        assertThat(parseQuery(rawQuery)).isEqualTo(expectedParams);
    }

    private void handleRequest(HttpExchange exchange)
            throws IOException
    {
        String path = exchange.getRequestURI().getPath();
        String rawQuery = exchange.getRequestURI().getRawQuery();
        recordedRequests.add(rawQuery == null ? path : path + "?" + rawQuery);
        Map<String, List<String>> params = parseQuery(rawQuery);

        Object body = switch (path) {
            case "/single_param", "/multi_param", "/array_sort" -> pageOf(sortItems(ITEMS, getSortTokens(params), Sorting.NullsOrder.LAST), getInt(params, "page", 1));
            case "/nullable_last" -> pageOf(sortNullableItems(NULLABLE_ITEMS, getSortTokens(params), Sorting.NullsOrder.LAST), getInt(params, "page", 1));
            case "/nullable_smallest" -> pageOf(sortNullableItems(NULLABLE_ITEMS, getSortTokens(params), Sorting.NullsOrder.SMALLEST), getInt(params, "page", 1));
            case "/nullable_largest" -> pageOf(sortNullableItems(NULLABLE_ITEMS, getSortTokens(params), Sorting.NullsOrder.LARGEST), getInt(params, "page", 1));
            case "/nested_events" -> pageOf(sortNestedEvents(NESTED_EVENTS, getSortTokens(params)), getInt(params, "page", 1));
            case "/deep_nested_events" -> pageOf(
                    sortNestedEvents(NESTED_EVENTS, getSortTokens(params)).stream()
                            .map(event -> Map.<String, Object>of("id", event.get("id"), "wrapper", Map.of("attributes", event.get("attributes"))))
                            .toList(),
                    getInt(params, "page", 1));
            case "/boolean_dir" -> {
                List<String> tokens = List.of();
                String field = getFirst(params, "sort[field]");
                String asc = getFirst(params, "sort[asc]");
                if (field != null && asc != null) {
                    tokens = List.of(Boolean.parseBoolean(asc) ? field : "-" + field);
                }
                yield pageOf(sortNestedEvents(NESTED_EVENTS, tokens), getInt(params, "page", 1));
            }
            case "/api/v2/logs/events", "/api/v2/audit/events", "/api/v2/events", "/api/v2/rum/events" -> {
                List<Map<String, Object>> sorted = sortNestedEvents(NESTED_EVENTS, getSortTokens(params));
                int index = getInt(params, "page[cursor]", 0);
                List<Map<String, Object>> slice = index < sorted.size() ? List.of(sorted.get(index)) : List.of();
                Map<String, Object> response = new LinkedHashMap<>();
                response.put("data", slice);
                if (index + 1 < sorted.size()) {
                    response.put("meta", Map.of("page", Map.of("after", String.valueOf(index + 1))));
                }
                yield response;
            }
            case "/api/v2/cases" -> {
                List<String> tokens = List.of();
                String field = getFirst(params, "sort[field]");
                String asc = getFirst(params, "sort[asc]");
                if (field != null && asc != null) {
                    tokens = List.of(Boolean.parseBoolean(asc) ? field : "-" + field);
                }
                List<Map<String, Object>> page = pageOf(sortNestedEvents(NESTED_EVENTS, tokens), getInt(params, "page[number]", 1));
                yield Map.of("data", page);
            }
            default -> List.of();
        };

        byte[] bytes = OBJECT_MAPPER.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static List<Map<String, Object>> pageOf(List<Map<String, Object>> rows, int page)
    {
        if (page < 1 || page > rows.size()) {
            return List.of();
        }
        return List.of(rows.get(page - 1));
    }

    private static List<Map<String, Object>> sortItems(List<Map<String, Object>> source, List<String> tokens, Sorting.NullsOrder nullsOrder)
    {
        List<Map<String, Object>> result = new ArrayList<>(source);
        if (tokens.isEmpty()) {
            return result;
        }
        result.sort((a, b) -> {
            for (String token : tokens) {
                boolean descending = token.startsWith("-");
                String field = descending ? token.substring(1) : token;
                int cmp = compareValues(a.get(field), b.get(field), !descending, nullsOrder);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        });
        return result;
    }

    private static List<Map<String, Object>> sortNullableItems(List<Map<String, Object>> source, List<String> tokens, Sorting.NullsOrder defaultNullsOrder)
    {
        List<Map<String, Object>> result = new ArrayList<>(source);
        if (tokens.isEmpty()) {
            return result;
        }
        result.sort((a, b) -> {
            for (String token : tokens) {
                boolean descending = token.startsWith("-");
                String field = descending ? token.substring(1) : token;
                Sorting.NullsOrder order = "bonus".equals(field) ? Sorting.NullsOrder.FIRST : defaultNullsOrder;
                int cmp = compareValues(a.get(field), b.get(field), !descending, order);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        });
        return result;
    }

    private static List<Map<String, Object>> sortNestedEvents(List<Map<String, Object>> source, List<String> tokens)
    {
        List<Map<String, Object>> result = new ArrayList<>(source);
        if (tokens.isEmpty()) {
            return result;
        }
        result.sort((a, b) -> {
            for (String token : tokens) {
                boolean descending = token.startsWith("-");
                String rawField = descending ? token.substring(1) : token;
                String attrField = "created".equals(rawField) ? "created_at" : rawField;
                Object av = ((Map<?, ?>) a.get("attributes")).get(attrField);
                Object bv = ((Map<?, ?>) b.get("attributes")).get(attrField);
                int cmp = compareValues(av, bv, !descending, Sorting.NullsOrder.LAST);
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        });
        return result;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareValues(Object a, Object b, boolean ascending, Sorting.NullsOrder nullsOrder)
    {
        if (a == null && b == null) {
            return 0;
        }
        if (a == null) {
            return nullsOrder.isNullsFirst(ascending) ? -1 : 1;
        }
        if (b == null) {
            return nullsOrder.isNullsFirst(ascending) ? 1 : -1;
        }
        int cmp = Comparator.<Comparable>naturalOrder().compare((Comparable) a, (Comparable) b);
        return ascending ? cmp : -cmp;
    }

    private static List<String> getSortTokens(Map<String, List<String>> params)
    {
        List<String> values = params.getOrDefault("sort", List.of());
        List<String> tokens = new ArrayList<>();
        for (String value : values) {
            for (String token : Splitter.on(',').omitEmptyStrings().split(value)) {
                tokens.add(token);
            }
        }
        return tokens;
    }

    private static Map<String, List<String>> parseQuery(String rawQuery)
    {
        Map<String, List<String>> result = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return result;
        }
        for (String part : Splitter.on('&').split(rawQuery)) {
            int eq = part.indexOf('=');
            String key = URLDecoder.decode(eq >= 0 ? part.substring(0, eq) : part, UTF_8);
            String value = URLDecoder.decode(eq >= 0 ? part.substring(eq + 1) : "", UTF_8);
            result.computeIfAbsent(key, _ -> new ArrayList<>()).add(value);
        }
        return result;
    }

    private static String getFirst(Map<String, List<String>> params, String key)
    {
        List<String> values = params.get(key);
        return values == null || values.isEmpty() ? null : values.getFirst();
    }

    private static int getInt(Map<String, List<String>> params, String key, int defaultValue)
    {
        String value = getFirst(params, key);
        return value == null ? defaultValue : Integer.parseInt(requireNonNullElse(value, String.valueOf(defaultValue)));
    }

    private static Map<String, Object> nullableItem(String name, Integer tax, Integer bonus)
    {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("name", name);
        item.put("tax", tax);
        item.put("bonus", bonus);
        return item;
    }
}
