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

import com.google.common.collect.ImmutableListMultimap;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.Response;
import io.airlift.http.client.testing.TestingResponse;
import io.trino.spi.block.SqlMap;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.block.MapValueBuilder.buildMapValue;
import static io.trino.spi.connector.SchemaTableName.schemaTableName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static pl.net.was.OpenApiSpec.SCHEMA_NAME;
import static pl.net.was.TestingOpenApiSpec.createMetadata;
import static pl.net.was.TestingOpenApiSpec.createSpec;

class TestOpenApiTableStatistics
{
    private static final String SPEC =
            """
            openapi: 3.1.0
            info:
              title: test
              version: '1'
            servers:
              - url: https://api.example.com
            paths:
              /single:
                get:
                  operationId: getSingle
                  parameters:
                    - name: optional_enum
                      in: query
                      schema:
                        type: string
                        enum: [a, b]
                    - name: optional_flag
                      in: query
                      schema:
                        type: boolean
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            required: [id, status, active, version, score, ratio, weight, day]
                            properties:
                              id:
                                type: integer
                                format: int32
                                minimum: 1
                                maximum: 100
                              status:
                                type: string
                                enum: [open, closed, open]
                              active:
                                type: boolean
                              version:
                                type: string
                                const: v1
                              score:
                                type: integer
                                exclusiveMinimum: 0
                                exclusiveMaximum: 10
                              ratio:
                                type: number
                                format: double
                                minimum: 0.0
                              weight:
                                type: number
                                format: float
                                const: 0.1
                              day:
                                type: string
                                format: date
                                enum: ['2024-01-01', '2024-01-10']
                              note:
                                type: [string, 'null']
              /fixed:
                get:
                  operationId: listFixed
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            minItems: 3
                            maxItems: 3
                            items:
                              type: object
                              required: [id]
                              properties:
                                id:
                                  type: integer
              /nullable_single:
                get:
                  operationId: getNullableSingle
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: [object, 'null']
                                properties:
                                  id:
                                    type: integer
                  x-trino:
                    resultsPath: $response.body#/results
              /nullable_fixed:
                get:
                  operationId: listNullableFixed
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: [array, 'null']
                            minItems: 2
                            maxItems: 2
                            items:
                              type: object
                              properties:
                                id:
                                  type: integer
              /untyped_array:
                get:
                  operationId: listUntypedArray
                  parameters:
                    - name: tag
                      in: query
                      schema:
                        type: string
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
              /union_items:
                get:
                  operationId: listUnionItems
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              oneOf:
                                - type: object
                                  required: [id, label]
                                  properties:
                                    id:
                                      type: integer
                                      const: 1
                                    label:
                                      type: string
                                      const: a
                                - type: object
                                  required: [id, label]
                                  properties:
                                    id:
                                      type: integer
                                      const: 10
                                    label:
                                      type: string
              /inventory:
                get:
                  operationId: getInventory
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            additionalProperties:
                              type: integer
                              format: int32
                              minimum: 0
              /map_filter:
                post:
                  operationId: filterByMap
                  x-trino:
                    sqlOperation: select
                  requestBody:
                    required: true
                    content:
                      application/json:
                        schema:
                          type: object
                          properties:
                            labels:
                              type: object
                              additionalProperties:
                                type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              labels:
                                type: object
                                additionalProperties:
                                  type: integer
              /items:
                get:
                  operationId: listItems
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: per_page
                      in: query
                      schema:
                        type: integer
                        default: 10
                    - name: state
                      in: query
                      schema:
                        type: string
                        enum: [open, closed, all]
                    - name: name
                      in: query
                      schema:
                        type: string
                    - name: since
                      in: query
                      schema:
                        type: string
                        format: date
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  required: [id, updated_on]
                                  properties:
                                    id:
                                      type: integer
                                    name:
                                      type: string
                                    updated_on:
                                      type: string
                                      format: date
                              total_results:
                                type: integer
                  x-trino:
                    pageParam: page
                    limitParam: per_page
                    resultsPath: $response.body#/results
                    totalResultsPath: $response.body#/total_results
                    parameterDefaults:
                      state: all
                    rangeFilters:
                      updated_on:
                        lowerParam: since
                        lowerInclusive: true
                        exact: true
                post:
                  operationId: createItem
                  requestBody:
                    required: true
                    content:
                      application/json:
                        schema:
                          type: object
                          properties:
                            id:
                              type: integer
                              const: 999
                  responses:
                    '201':
                      description: Created
              /items/{item_id}:
                get:
                  operationId: getItem
                  parameters:
                    - name: item_id
                      in: path
                      required: true
                      schema:
                        type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            required: [id, updated_on]
                            properties:
                              id:
                                type: integer
                              name:
                                type: string
                              updated_on:
                                type: string
                                format: date
              /exact_range:
                get:
                  operationId: listExactRange
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: since
                      in: query
                      schema:
                        type: string
                        format: date
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [updated_on]
                              properties:
                                updated_on:
                                  type: string
                                  format: date
                  x-trino:
                    pageParam: page
                    rangeFilters:
                      updated_on:
                        lowerParam: since
                        lowerInclusive: true
                        exact: true
              /inexact_range:
                get:
                  operationId: listInexactRange
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: min_id
                      in: query
                      schema:
                        type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [id]
                              properties:
                                id:
                                  type: integer
                                  minimum: 0
                                  maximum: 100
                  x-trino:
                    pageParam: page
                    parameterDefaults:
                      min_id: 1
                    rangeFilters:
                      id:
                        lowerParam: min_id
                        lowerInclusive: true
                        exact: false
              /paged_only:
                get:
                  operationId: listPagedOnly
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: per_page
                      in: query
                      schema:
                        type: integer
                        default: 5
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              total_pages:
                                type: integer
                  x-trino:
                    pageParam: page
                    limitParam: per_page
                    resultsPath: $response.body#/results
                    totalPagesPath: $response.body#/total_pages
                    maxPages: 3
              /capped_unknown_size:
                get:
                  operationId: listCappedUnknownSize
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                    - name: per_page
                      in: query
                      schema:
                        type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              total:
                                type: integer
                  x-trino:
                    pageParam: page
                    limitParam: per_page
                    resultsPath: $response.body#/results
                    totalResultsPath: $response.body#/total
                    maxPages: 1
                    probeLimit: 0
              /offset_items:
                get:
                  operationId: listOffsetItems
                  parameters:
                    - name: offset
                      in: query
                      schema:
                        type: integer
                    - name: limit
                      in: query
                      schema:
                        type: integer
                        default: 10
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              total:
                                type: integer
                  x-trino:
                    offsetParam: offset
                    limitParam: limit
                    resultsPath: $response.body#/results
                    totalResultsPath: $response.body#/total
                    maxResults: 25
                    probeLimit: 0
              /cursor_items:
                get:
                  operationId: listCursorItems
                  parameters:
                    - name: cursor
                      in: query
                      schema:
                        type: string
                    - name: limit
                      in: query
                      schema:
                        type: integer
                        default: 10
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              data:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              next:
                                type: string
                              total:
                                type: integer
                  x-trino:
                    cursorParam: cursor
                    nextCursorPath: $response.body#/next
                    limitParam: limit
                    resultsPath: $response.body#/data
                    totalResultsPath: $response.body#/total
              /unpaginated_total:
                get:
                  operationId: listUnpaginatedTotal
                  parameters:
                    - name: limit
                      in: query
                      schema:
                        type: integer
                        default: 10
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              total:
                                type: integer
                  x-trino:
                    limitParam: limit
                    resultsPath: $response.body#/results
                    totalResultsPath: $response.body#/total
              /competing_update:
                put:
                  operationId: putCompetingUpdate
                  parameters:
                    - name: page
                      in: query
                      schema:
                        type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              results:
                                type: array
                                items:
                                  type: object
                                  properties:
                                    id:
                                      type: integer
                              total:
                                type: integer
                  x-trino:
                    sqlOperation: [select, update]
                    pageParam: page
                    resultsPath: $response.body#/results
                    totalResultsPath: $response.body#/total
                patch:
                  operationId: patchCompetingUpdate
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              id:
                                type: integer
                  x-trino:
                    sqlOperation: update
              /required_items/{owner}:
                get:
                  operationId: listRequiredItems
                  parameters:
                    - name: owner
                      in: path
                      required: true
                      schema:
                        type: string
                    - name: page
                      in: query
                      schema:
                        type: integer
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: array
                            items:
                              type: object
                              required: [id]
                              properties:
                                id:
                                  type: integer
                  x-trino:
                    pageParam: page
                    totalResultsPath: $response.header#X-Total-Count
              /write_only:
                post:
                  operationId: createOnly
                  requestBody:
                    required: true
                    content:
                      application/json:
                        schema:
                          type: object
                          properties:
                            name:
                              type: string
                  responses:
                    '200':
                      description: OK
                      content:
                        application/json:
                          schema:
                            type: object
                            properties:
                              id:
                                type: integer
            """;

    @TempDir
    Path tempDir;

    @Test
    void testSingleObjectAndSchemaColumnStatistics()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "single"));

        TableStatistics stats = metadata.getTableStatistics(createSession(config, Map.of()), table);

        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(1));
        assertThat(columnStats(stats, spec, "single", "id")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setRange(new DoubleRange(1, 100))
                .build());
        assertThat(columnStats(stats, spec, "single", "status")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(2))
                .build());
        assertThat(columnStats(stats, spec, "single", "active")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(2))
                .build());
        assertThat(columnStats(stats, spec, "single", "version")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(1))
                .setDataSize(Estimate.of(2))
                .build());
        // exclusive bounds on integer narrow to [1, 9]
        assertThat(columnStats(stats, spec, "single", "score")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setRange(new DoubleRange(1, 9))
                .build());
        // half-bounded range with only minimum
        assertThat(columnStats(stats, spec, "single", "ratio")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setRange(new DoubleRange(0, Double.POSITIVE_INFINITY))
                .build());
        // REAL constants convert through 32-bit float to match Trino's StatsUtil representation
        assertThat(columnStats(stats, spec, "single", "weight")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(1))
                .setRange(new DoubleRange(0.1f, 0.1f))
                .build());
        assertThat(columnStats(stats, spec, "single", "day")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(2))
                .setRange(new DoubleRange((double) LocalDate.of(2024, 1, 1).toEpochDay(), (double) LocalDate.of(2024, 1, 10).toEpochDay()))
                .build());
        assertThat(stats.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "single", "note"));
        // unconstrained optional request-only enum/boolean columns produce NULL rows and must not emit schema NDV
        assertThat(stats.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "single", "optional_enum"));
        assertThat(stats.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "single", "optional_flag"));
    }

    @Test
    void testFixedArrayNullableResponsesUntypedArraysUnionsAndMaps()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        ConnectorSession session = createSession(config, Map.of());

        TableStatistics fixedStats = metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "fixed")));
        assertThat(fixedStats.getRowCount()).isEqualTo(Estimate.of(3));
        assertThat(columnStats(fixedStats, spec, "fixed", "id").getNullsFraction()).isEqualTo(Estimate.zero());

        // nullable results and OpenAPI 3.1 arrays without items must not claim a fixed row count
        assertThat(metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "nullable_single"))).getRowCount())
                .isEqualTo(Estimate.unknown());
        assertThat(metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "nullable_fixed"))).getRowCount())
                .isEqualTo(Estimate.unknown());
        assertThat(metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "untyped_array"))).getRowCount())
                .isEqualTo(Estimate.unknown());

        // union alternatives combine all allowed values and ranges conservatively (oneOf fields remain nullable)
        TableStatistics unionStats = metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "union_items")));
        assertThat(columnStats(unionStats, spec, "union_items", "id")).isEqualTo(ColumnStatistics.builder()
                .setDistinctValuesCount(Estimate.of(2))
                .setRange(new DoubleRange(1, 10))
                .build());
        // second alternative has unbounded label, so union must not claim const 'a'
        assertThat(unionStats.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "union_items", "label"));

        TableStatistics mapStats = metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "inventory")));
        assertThat(mapStats.getRowCount()).isEqualTo(Estimate.unknown());
        assertThat(columnStats(mapStats, spec, "inventory", "key").getNullsFraction()).isEqualTo(Estimate.zero());
        assertThat(columnStats(mapStats, spec, "inventory", "value").getRange()).contains(new DoubleRange(0, Double.POSITIVE_INFINITY));
    }

    @Test
    void testNonOrderableMapPredicateDoesNotFail()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        ConnectorSession session = createSession(config, Map.of());
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "map_filter"));
        MapType mapType = new MapType(VARCHAR, BIGINT, new TypeOperators());
        SqlMap mapValue = buildMapValue(mapType, 1, (keyBuilder, valueBuilder) -> {
            VARCHAR.writeSlice(keyBuilder, utf8Slice("a"));
            BIGINT.writeLong(valueBuilder, 1L);
        });
        OpenApiTableHandle filtered = applyFilter(metadata, session, table, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "map_filter", "labels"), Domain.singleValue(mapType, mapValue))));

        TableStatistics stats = metadata.getTableStatistics(session, filtered);
        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(1));
        assertThat(columnStats(stats, spec, "map_filter", "labels")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(1))
                .build());
    }

    @Test
    void testMultiPathTablePrefersSingleObjectPathAndAccountsForLocalFilters()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        ConnectorSession session = createSession(config, Map.of());
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items"));
        ColumnHandle itemId = columnHandle(spec, "items", "item_id");
        ColumnHandle name = columnHandle(spec, "items", "name");
        ColumnHandle state = columnHandle(spec, "items", "state");

        // item_id selects GET /items/{item_id}; unsent response-field filter on name does not multiply combinations
        OpenApiTableHandle withName = applyFilter(metadata, session, table, TupleDomain.withColumnDomains(Map.of(
                itemId, Domain.multipleValues(BIGINT, List.of(1L, 2L, 3L)),
                name, Domain.multipleValues(VARCHAR, List.of(utf8Slice("a"), utf8Slice("b"))))));

        TableStatistics stats = metadata.getTableStatistics(session, withName);
        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(3));
        assertThat(columnStats(stats, spec, "items", "item_id")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(3))
                .setRange(new DoubleRange(1, 3))
                .build());
        // POST /items has const: 999 on id, which must not leak into SELECT statistics
        assertThat(columnStats(stats, spec, "items", "id").getDistinctValuesCount()).isEqualTo(Estimate.unknown());
        assertThat(columnStats(stats, spec, "items", "id").getRange()).isEmpty();

        // unsent request-only parameter (state) is NULL on GET /items/{item_id} rows, so the local filter rejects all rows
        OpenApiTableHandle withUnsatisfiableState = applyFilter(metadata, session, table, TupleDomain.withColumnDomains(Map.of(
                itemId, Domain.multipleValues(BIGINT, List.of(1L, 2L, 3L)),
                state, Domain.multipleValues(VARCHAR, List.of(utf8Slice("open"), utf8Slice("closed"))))));
        assertThat(metadata.getTableStatistics(session, withUnsatisfiableState).getRowCount()).isEqualTo(Estimate.zero());
    }

    @Test
    void testInexactRangeDoesNotNarrowScanRangeOrEmitBoundDefault()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        ConnectorSession session = createSession(config, Map.of());
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "inexact_range"));

        // id BETWEEN 5 AND 10 sends min_id=5 (inexact) without enforcing the upper bound
        OpenApiTableHandle filtered = applyFilter(metadata, session, table, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "inexact_range", "id"), Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 5L, true, 10L, true)), false))));

        TableStatistics stats = metadata.getTableStatistics(session, filtered);
        // scan keeps the schema range [0, 100] so Trino's residual FilterNode estimates selectivity accurately
        assertThat(columnStats(stats, spec, "inexact_range", "id").getRange()).contains(new DoubleRange(0, 100));
        // min_id is supplied by the range bound, so rows get NULL instead of its parameterDefault (1)
        assertThat(stats.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "inexact_range", "min_id"));

        // exact range filter on a single-path table IS enforced on all select paths, so scan range is narrowed
        OpenApiTableHandle exactRangeTable = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "exact_range"));
        long day = LocalDate.of(2024, 1, 15).toEpochDay();
        OpenApiTableHandle exactRangeFiltered = applyFilter(metadata, session, exactRangeTable, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "exact_range", "updated_on"), Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DATE, day)), false))));
        TableStatistics exactRangeStats = metadata.getTableStatistics(session, exactRangeFiltered);
        assertThat(columnStats(exactRangeStats, spec, "exact_range", "updated_on").getRange())
                .contains(new DoubleRange((double) day, Double.POSITIVE_INFINITY));
    }

    @Test
    void testProbeTotalResultsCachingConcurrencyAndCredentials()
            throws Exception
    {
        OpenApiConfig config = newConfig()
                .setBearerTokenCredentialName("token")
                .setAllowInsecureHttp(true);
        OpenApiSpec spec = createSpec(config);
        List<URI> requests = new CopyOnWriteArrayList<>();
        AtomicInteger callCount = new AtomicInteger();
        OpenApiMetadata metadata = createMetadata(config, spec, request -> {
            requests.add(request.getUri());
            callCount.incrementAndGet();
            return jsonResponse("{\"results\": [{\"id\": 1, \"updated_on\": \"2024-02-01\"}], \"total_results\": 42}");
        });
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items"));

        // distinct query IDs each probe fresh
        TableStatistics firstQuery = metadata.getTableStatistics(createSession(config, Map.of()), table);
        assertThat(firstQuery.getRowCount()).isEqualTo(Estimate.of(42));
        assertThat(requests).singleElement().satisfies(uri -> {
            assertThat(uri.getPath()).isEqualTo("/items");
            assertThat(uri.getQuery().split("&")).containsExactlyInAnyOrder("page=1", "state=all");
        });
        assertThat(columnStats(firstQuery, spec, "items", "state")).isEqualTo(ColumnStatistics.builder()
                .setNullsFraction(Estimate.zero())
                .setDistinctValuesCount(Estimate.of(1))
                .setDataSize(Estimate.of(42 * 3))
                .build());

        assertThat(metadata.getTableStatistics(createSession(config, Map.of()), table).getRowCount()).isEqualTo(Estimate.of(42));
        assertThat(callCount.get()).isEqualTo(2);

        // repeated and concurrent calls within the same query ID reuse the single probed row count
        requests.clear();
        callCount.set(0);
        ConnectorSession sameQuerySession = createSession(config, Map.of());
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = newFixedThreadPool(4)) {
            List<Future<TableStatistics>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                OpenApiTableHandle handle = i % 2 == 0 ? table : table.cloneWithLimit(5);
                futures.add(executor.submit(() -> {
                    assertThat(start.await(5, SECONDS)).isTrue();
                    return metadata.getTableStatistics(sameQuerySession, handle);
                }));
            }
            start.countDown();
            for (Future<TableStatistics> future : futures) {
                assertThat(future.get(5, SECONDS).getRowCount()).isEqualTo(Estimate.of(42));
            }
        }
        assertThat(callCount.get()).isEqualTo(1);

        // distinct queries with different per-user credentials and http_cache_enabled probe independently
        ConnectorSession userSession = TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser("alice").withExtraCredentials(Map.of("token", "secret")).build())
                .setPropertyMetadata(new OpenApiSessionProperties(config).getSessionProperties())
                .setPropertyValues(Map.of("http_cache_enabled", false))
                .build();
        assertThat(metadata.getTableStatistics(userSession, table).getRowCount()).isEqualTo(Estimate.of(42));
        assertThat(callCount.get()).isEqualTo(2);

        // pushed-down range filter is sent in the probe, while scan range stays unnarrowed because GET /items/{item_id} does not enforce it
        requests.clear();
        long day = LocalDate.of(2024, 1, 15).toEpochDay();
        OpenApiTableHandle rangeFiltered = applyFilter(metadata, createSession(config, Map.of()), table, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "items", "updated_on"), Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DATE, day)), false))));
        TableStatistics rangeStats = metadata.getTableStatistics(createSession(config, Map.of()), rangeFiltered);
        assertThat(rangeStats.getRowCount()).isEqualTo(Estimate.of(42));
        assertThat(requests).singleElement().satisfies(uri -> {
            assertThat(uri.getPath()).isEqualTo("/items");
            assertThat(uri.getQuery().split("&")).containsExactlyInAnyOrder("page=1", "since=2024-01-15", "state=all");
        });
        assertThat(columnStats(rangeStats, spec, "items", "updated_on").getRange()).isEmpty();
    }

    @Test
    void testProbeUsesProbeLimitAndRoundsMaxResultsToCompletePages()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        List<URI> requests = new ArrayList<>();
        OpenApiMetadata metadata = createMetadata(config, spec, request -> {
            requests.add(request.getUri());
            return jsonResponse("{\"results\": [], \"total\": 100}");
        });

        // spec sets limit default=10, probeLimit=0, maxResults=25 -> execution reads ceil(25/10)=3 pages = 30 rows
        TableStatistics stats = metadata.getTableStatistics(createSession(config, Map.of()), spec.getTableHandle(schemaTableName(SCHEMA_NAME, "offset_items")));
        assertThat(requests).singleElement().satisfies(uri -> {
            assertThat(uri.getPath()).isEqualTo("/offset_items");
            assertThat(uri.getQuery().split("&")).containsExactlyInAnyOrder("offset=0", "limit=0");
        });
        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(30));

        // session probe_limit overrides spec
        requests.clear();
        metadata.getTableStatistics(createSession(config, Map.of("probe_limit", "1")), spec.getTableHandle(schemaTableName(SCHEMA_NAME, "offset_items")));
        assertThat(requests).singleElement().satisfies(uri -> {
            assertThat(uri.getPath()).isEqualTo("/offset_items");
            assertThat(uri.getQuery().split("&")).containsExactlyInAnyOrder("offset=0", "limit=1");
        });
    }

    @Test
    void testProbeIgnoresProbeLimitWhenMaxPagesNeedsRegularPageSize()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        List<URI> requests = new ArrayList<>();
        OpenApiMetadata metadata = createMetadata(config, spec, request -> {
            requests.add(request.getUri());
            return jsonResponse("{\"results\": [{\"id\": 1}, {\"id\": 2}], \"total\": 100}");
        });

        // capped_unknown_size has probeLimit=0 and maxPages=1 without a declared page size, so it fetches regular page 1
        TableStatistics stats = metadata.getTableStatistics(createSession(config, Map.of()), spec.getTableHandle(schemaTableName(SCHEMA_NAME, "capped_unknown_size")));
        assertThat(requests).containsExactly(URI.create("https://api.example.com/capped_unknown_size?page=1"));
        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(2));
    }

    @Test
    void testProbeTotalPagesCapsByMaxPagesAndIgnoresProbeLimit()
            throws IOException
    {
        OpenApiConfig config = newConfig().setProbeLimit(new ProbeLimit(OptionalInt.of(1)));
        OpenApiSpec spec = createSpec(config);
        List<URI> requests = new ArrayList<>();
        OpenApiMetadata metadata = createMetadata(config, spec, request -> {
            requests.add(request.getUri());
            return jsonResponse("{\"results\": [{\"id\": 1}, {\"id\": 2}, {\"id\": 3}, {\"id\": 4}], \"total_pages\": 5}");
        });

        TableStatistics stats = metadata.getTableStatistics(createSession(config, Map.of()), spec.getTableHandle(schemaTableName(SCHEMA_NAME, "paged_only")));
        // probeLimit must not be applied when only totalPagesPath is declared; 4 rows on page 1 * min(5, maxPages=3) = 12
        assertThat(requests).containsExactly(URI.create("https://api.example.com/paged_only?page=1"));
        assertThat(stats.getRowCount()).isEqualTo(Estimate.of(12));
    }

    @Test
    void testCursorPaginationDoesNotTreatEmptyOrShortPageWithNextCursorAsEnd()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "cursor_items"));

        // empty page with a continuation cursor and omitted total must return unknown, not 0
        OpenApiMetadata continuingMetadata = createMetadata(config, spec, _ -> jsonResponse("{\"data\": [], \"next\": \"abc\"}"));
        assertThat(continuingMetadata.getTableStatistics(createSession(config, Map.of()), table).getRowCount())
                .isEqualTo(Estimate.unknown());

        // page without a continuation cursor establishes the exact count
        OpenApiMetadata finalPageMetadata = createMetadata(config, spec, _ -> jsonResponse("{\"data\": [{\"id\": 1}]}"));
        assertThat(finalPageMetadata.getTableStatistics(createSession(config, Map.of()), table).getRowCount())
                .isEqualTo(Estimate.of(1));
    }

    @Test
    void testSkipsUnpaginatedTotalsAndCompetingWriteOperations()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        ConnectorSession session = createSession(config, Map.of());

        // unpaginated operation declaring totalResultsPath must not probe or report collection-wide totals
        assertThat(metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "unpaginated_total"))).getRowCount())
                .isEqualTo(Estimate.unknown());

        // PUT with sqlOperation: [select, update] alongside PATCH update must never be probed during planning
        assertThat(metadata.getTableStatistics(session, spec.getTableHandle(schemaTableName(SCHEMA_NAME, "competing_update"))).getRowCount())
                .isEqualTo(Estimate.unknown());
    }

    @Test
    void testProbeHeaderTotalAndMissingRequiredFilter()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        List<URI> requests = new ArrayList<>();
        OpenApiMetadata metadata = createMetadata(config, spec, request -> {
            requests.add(request.getUri());
            return new TestingResponse(
                    HttpStatus.OK,
                    ImmutableListMultimap.of(HeaderName.of("X-Total-Count"), "17"),
                    "[{\"id\": 1}]".getBytes(UTF_8));
        });
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "required_items"));

        // missing required owner must not probe, while still returning column stats
        TableStatistics missingRequired = metadata.getTableStatistics(createSession(config, Map.of()), table);
        assertThat(requests).isEmpty();
        assertThat(missingRequired.getRowCount()).isEqualTo(Estimate.unknown());
        assertThat(columnStats(missingRequired, spec, "required_items", "id").getNullsFraction()).isEqualTo(Estimate.zero());
        assertThat(missingRequired.getColumnStatistics()).doesNotContainKey(columnHandle(spec, "required_items", "owner"));

        // single owner value probes and reads X-Total-Count
        OpenApiTableHandle withOwner = applyFilter(metadata, createSession(config, Map.of()), table, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "required_items", "owner"), Domain.singleValue(VARCHAR, utf8Slice("trinodb")))));
        TableStatistics probed = metadata.getTableStatistics(createSession(config, Map.of()), withOwner);
        assertThat(requests).containsExactly(URI.create("https://api.example.com/required_items/trinodb?page=1"));
        assertThat(probed.getRowCount()).isEqualTo(Estimate.of(17));

        // multiple owner values do not probe
        requests.clear();
        OpenApiTableHandle multiOwner = applyFilter(metadata, createSession(config, Map.of()), table, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "required_items", "owner"), Domain.multipleValues(VARCHAR, List.of(utf8Slice("a"), utf8Slice("b"))))));
        assertThat(metadata.getTableStatistics(createSession(config, Map.of()), multiOwner).getRowCount()).isEqualTo(Estimate.unknown());
        assertThat(requests).isEmpty();
    }

    @Test
    void testProbeCanBeDisabledSkipsFilteredPageAndMakesSingleAttemptOnError()
            throws IOException
    {
        OpenApiConfig disabledConfig = newConfig().setTableStatisticsProbeEnabled(false);
        OpenApiSpec spec = createSpec(disabledConfig);
        OpenApiMetadata disabledMetadata = createMetadata(disabledConfig, spec);
        OpenApiTableHandle items = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items"));
        TableStatistics disabledStats = disabledMetadata.getTableStatistics(createSession(disabledConfig, Map.of()), items);
        assertThat(disabledStats.getRowCount()).isEqualTo(Estimate.unknown());
        assertThat(columnStats(disabledStats, spec, "items", "id").getNullsFraction()).isEqualTo(Estimate.zero());

        // session property disables probing even when catalog config enables it
        OpenApiConfig enabledConfig = newConfig().setMaxRetries(3);
        OpenApiMetadata enabledMetadata = createMetadata(enabledConfig, spec);
        assertThat(enabledMetadata.getTableStatistics(createSession(enabledConfig, Map.of("table_statistics_probe_enabled", false)), items).getRowCount())
                .isEqualTo(Estimate.unknown());

        // explicit filter on page skips probing (reading only one page, not total_results)
        OpenApiTableHandle singlePage = applyFilter(enabledMetadata, createSession(enabledConfig, Map.of()), items, TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "items", "page"), Domain.singleValue(BIGINT, 2L))));
        assertThat(enabledMetadata.getTableStatistics(createSession(enabledConfig, Map.of()), singlePage).getRowCount())
                .isEqualTo(Estimate.unknown());

        // transient 503 fails after a single attempt without retrying and falls back to unknown row count
        AtomicInteger attempts = new AtomicInteger();
        OpenApiMetadata failingMetadata = createMetadata(enabledConfig, spec, _ -> {
            attempts.incrementAndGet();
            return new TestingResponse(HttpStatus.SERVICE_UNAVAILABLE, ImmutableListMultimap.of(), "busy".getBytes(UTF_8));
        });
        TableStatistics fallbackStats = failingMetadata.getTableStatistics(createSession(enabledConfig, Map.of()), items);
        assertThat(attempts.get()).isEqualTo(1);
        assertThat(fallbackStats.getRowCount()).isEqualTo(Estimate.unknown());
        assertThat(columnStats(fallbackStats, spec, "items", "id").getNullsFraction()).isEqualTo(Estimate.zero());

        // write-only tables return empty statistics without making requests
        assertThat(enabledMetadata.getTableStatistics(createSession(enabledConfig, Map.of()), spec.getTableHandle(schemaTableName(SCHEMA_NAME, "write_only"))))
                .isEqualTo(TableStatistics.empty());
    }

    @Test
    void testApplyFilterDoesNotPrecalculateStatistics()
            throws IOException
    {
        OpenApiConfig config = newConfig();
        OpenApiSpec spec = createSpec(config);
        OpenApiMetadata metadata = createMetadata(config, spec);
        OpenApiTableHandle table = spec.getTableHandle(schemaTableName(SCHEMA_NAME, "items"));
        var result = metadata.applyFilter(createSession(config, Map.of()), table, new Constraint(TupleDomain.withColumnDomains(Map.of(
                columnHandle(spec, "items", "item_id"), Domain.singleValue(BIGINT, 1L)))));
        assertThat(result).isPresent();
        assertThat(result.get().isPrecalculateStatistics()).isFalse();
    }

    private static OpenApiTableHandle applyFilter(OpenApiMetadata metadata, ConnectorSession session, OpenApiTableHandle table, TupleDomain<ColumnHandle> constraint)
    {
        return (OpenApiTableHandle) metadata.applyFilter(session, table, new Constraint(constraint))
                .orElseThrow()
                .getHandle();
    }

    private static ColumnStatistics columnStats(TableStatistics stats, OpenApiSpec spec, String table, String column)
    {
        ColumnStatistics columnStatistics = stats.getColumnStatistics().get(columnHandle(spec, table, column));
        assertThat(columnStatistics).as("stats for %s.%s", table, column).isNotNull();
        return columnStatistics;
    }

    private static ColumnHandle columnHandle(OpenApiSpec spec, String table, String column)
    {
        return spec.getTables().get(table).stream()
                .filter(c -> c.getName().equals(column))
                .map(OpenApiColumn::getHandle)
                .findFirst()
                .orElseThrow();
    }

    private static Response jsonResponse(String body)
    {
        return new TestingResponse(HttpStatus.OK, ImmutableListMultimap.of(HeaderName.of("Content-Type"), "application/json"), body.getBytes(UTF_8));
    }

    private static ConnectorSession createSession(OpenApiConfig config, Map<String, Object> sessionProperties)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new OpenApiSessionProperties(config).getSessionProperties())
                .setPropertyValues(sessionProperties)
                .build();
    }

    private OpenApiConfig newConfig()
            throws IOException
    {
        return new OpenApiConfig()
                .setSpecLocation(Files.writeString(tempDir.resolve("spec.yaml"), SPEC).toString())
                .setMaxRetries(0);
    }
}
