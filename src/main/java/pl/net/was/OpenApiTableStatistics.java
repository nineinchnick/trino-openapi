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

import com.google.common.cache.Cache;
import com.google.common.math.LongMath;
import io.airlift.log.Logger;
import io.airlift.slice.SizeOf;
import io.airlift.slice.Slice;
import io.swagger.v3.oas.models.media.Schema;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.StatsUtil;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static java.lang.Boolean.TRUE;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.isFinite;
import static java.lang.Double.isNaN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.math.BigDecimal.ONE;
import static java.math.RoundingMode.CEILING;
import static java.math.RoundingMode.FLOOR;
import static java.util.Objects.requireNonNull;
import static pl.net.was.OpenApiSessionProperties.isHttpCacheEnabled;
import static pl.net.was.OpenApiSessionProperties.isTableStatisticsProbeEnabled;
import static pl.net.was.OpenApiSpec.ROW_ID;

final class OpenApiTableStatistics
{
    private static final Logger log = Logger.get(OpenApiTableStatistics.class);
    private static final long MAX_PROBE_CACHE_BYTES = 1024 * 1024;
    private static final long MAX_PROBE_KEY_BYTES = 64 * 1024;
    private static final Duration PROBE_CACHE_EXPIRATION = Duration.ofMinutes(5);

    private final OpenApiSpec spec;
    private final OpenApiClient client;
    private final ProbeLimit probeLimit;
    // Trino can request statistics multiple times for the same query (for example in SHOW STATS, or after pushing down LIMIT/TopN)
    private final Cache<ProbeKey, Estimate> probeCache = EvictableCacheBuilder.newBuilder()
            .maximumWeight(MAX_PROBE_CACHE_BYTES)
            .weigher((ProbeKey key, Estimate _) -> key.weight())
            .expireAfterWrite(PROBE_CACHE_EXPIRATION)
            .build();

    OpenApiTableStatistics(OpenApiSpec spec, OpenApiClient client, ProbeLimit probeLimit)
    {
        this.spec = requireNonNull(spec, "spec is null");
        this.client = requireNonNull(client, "client is null");
        this.probeLimit = requireNonNull(probeLimit, "probeLimit is null");
    }

    TableStatistics getTableStatistics(ConnectorSession session, OpenApiTableHandle table)
    {
        if (table.getSelectPaths().isEmpty()) {
            return TableStatistics.empty();
        }
        List<OpenApiColumn> columns = spec.getTables().get(table.getSchemaTableName().getTableName());
        if (columns == null) {
            return TableStatistics.empty();
        }
        Map<ColumnHandle, Domain> pushedDomains = table.getConstraint().getDomains().orElse(Map.of());
        Optional<HttpPath> selectedPath = PathSelector.selectPath(
                columns,
                table.getSelectPaths(),
                column -> pushedDomains.containsKey(column.getHandle()));
        Set<OpenApiColumn> rangeBoundParams = selectedPath
                .map(httpPath -> RangePushdown.getBoundValues(columns, httpPath, table.getConstraint()).keySet())
                .orElse(Set.of());

        Estimate rowCount = estimateRowCount(session, table, columns, pushedDomains, selectedPath);
        TableStatistics.Builder builder = TableStatistics.builder()
                .setRowCount(rowCount);
        for (OpenApiColumn column : columns) {
            if (column.getName().equals(ROW_ID)) {
                continue;
            }
            ColumnStatistics columnStatistics = buildColumnStatistics(table, columns, column, pushedDomains, selectedPath, rangeBoundParams, rowCount);
            if (!columnStatistics.equals(ColumnStatistics.empty())) {
                builder.setColumnStatistics(column.getHandle(), columnStatistics);
            }
        }
        return builder.build();
    }

    private Estimate estimateRowCount(
            ConnectorSession session,
            OpenApiTableHandle table,
            List<OpenApiColumn> columns,
            Map<ColumnHandle, Domain> pushedDomains,
            Optional<HttpPath> selectedPath)
    {
        if (selectedPath.isEmpty()) {
            return Estimate.unknown();
        }
        HttpPath httpPath = selectedPath.get();
        if (hasUnsatisfiableLocalFilter(table, columns, httpPath, pushedDomains)) {
            return Estimate.zero();
        }
        OptionalLong combinations = countFilterCombinations(columns, httpPath, pushedDomains);
        if (combinations.isPresent() && combinations.orElseThrow() == 0) {
            return Estimate.zero();
        }
        OptionalLong fixedRowCount = spec.getFixedRowCount(table.getSchemaTableName(), httpPath);
        if (fixedRowCount.isPresent()) {
            if (combinations.isEmpty()) {
                return Estimate.unknown();
            }
            return Estimate.of((double) LongMath.saturatedMultiply(fixedRowCount.orElseThrow(), combinations.orElseThrow()));
        }
        if (combinations.isEmpty() || combinations.orElseThrow() != 1 || !isTableStatisticsProbeEnabled(session)) {
            return Estimate.unknown();
        }
        return probeRowCount(session, table, columns, httpPath, pushedDomains);
    }

    // a pushed filter on a parameter that the selected path neither sends nor returns in its response leaves that column NULL on every row,
    // so the connector's local row filter rejects all rows
    private boolean hasUnsatisfiableLocalFilter(
            OpenApiTableHandle table,
            List<OpenApiColumn> columns,
            HttpPath httpPath,
            Map<ColumnHandle, Domain> pushedDomains)
    {
        for (OpenApiColumn column : columns) {
            if (!isParameter(column) || isSentByPath(column, httpPath)) {
                continue;
            }
            Domain domain = pushedDomains.get(column.getHandle());
            if (domain == null || spec.hasResponseField(table.getSchemaTableName(), httpPath, column)) {
                continue;
            }
            Object defaultValue = column.getParameterDefaults().get(httpPath);
            if (!domain.includesNullableValue(defaultValue)) {
                return true;
            }
        }
        return false;
    }

    private Estimate probeRowCount(
            ConnectorSession session,
            OpenApiTableHandle table,
            List<OpenApiColumn> columns,
            HttpPath httpPath,
            Map<ColumnHandle, Domain> pushedDomains)
    {
        Map<ColumnHandle, Domain> probeDomains = new HashMap<>();
        for (OpenApiColumn column : columns) {
            Domain domain = pushedDomains.get(column.getHandle());
            if (domain == null) {
                continue;
            }
            if (isSentByPath(column, httpPath) || column.getRangeFilters().containsKey(httpPath)) {
                probeDomains.put(column.getHandle(), domain);
            }
        }
        TupleDomain<ColumnHandle> probeConstraint = probeDomains.isEmpty() ? TupleDomain.none() : TupleDomain.withColumnDomains(probeDomains);
        OpenApiTableHandle probeTable = table.toBuilder()
                .setConstraint(probeConstraint)
                .setLimit(OptionalLong.empty())
                .setSortItem(Optional.empty())
                .build();
        if (!client.canProbeRowCount(probeTable, httpPath)) {
            return Estimate.unknown();
        }
        ProbeKey cacheKey = ProbeKey.create(session.getQueryId(), table.getSchemaTableName(), probeConstraint);
        if (cacheKey.retainedSizeInBytes() > MAX_PROBE_KEY_BYTES) {
            return executeProbe(session, probeTable);
        }
        return uncheckedCacheGet(probeCache, cacheKey, () -> executeProbe(session, probeTable));
    }

    private Estimate executeProbe(ConnectorSession session, OpenApiTableHandle probeTable)
    {
        try {
            OptionalLong probedCount = client.probeRowCount(session, probeTable, probeLimit, !isHttpCacheEnabled(session));
            if (probedCount.isPresent()) {
                return Estimate.of((double) probedCount.orElseThrow());
            }
        }
        catch (RuntimeException e) {
            log.debug(e, "Failed to probe table statistics for %s", probeTable.getSchemaTableName());
        }
        return Estimate.unknown();
    }

    private ColumnStatistics buildColumnStatistics(
            OpenApiTableHandle table,
            List<OpenApiColumn> columns,
            OpenApiColumn column,
            Map<ColumnHandle, Domain> pushedDomains,
            Optional<HttpPath> selectedPath,
            Set<OpenApiColumn> rangeBoundParams,
            Estimate rowCount)
    {
        Domain pushedDomain = pushedDomains.get(column.getHandle());
        boolean pushedDomainEnforced = pushedDomain != null
                && (isParameter(column) || RangePushdown.isEnforcedByAllPaths(columns, table.getSelectPaths(), pushedDomains, column, pushedDomain));
        // when a range filter supplies a parameter's bound, the record converter outputs NULL for that parameter instead of its default
        Object requestDefault = column.isRequestOnly() && pushedDomain == null && selectedPath.isPresent() && !rangeBoundParams.contains(column)
                ? column.getParameterDefaults().get(selectedPath.get())
                : null;
        // unconstrained request-only parameters without a default are NULL in returned rows unless populated by a dynamic filter,
        // so reporting schema distinct counts or ranges would misrepresent the values actually returned
        if (column.isRequestOnly() && !pushedDomainEnforced && requestDefault == null) {
            return ColumnStatistics.empty();
        }
        List<Schema<?>> schemas = getCandidateSchemas(table, column, selectedPath);

        Estimate nullsFraction = estimateNullsFraction(table, column, pushedDomain, pushedDomainEnforced, requestDefault, selectedPath);
        Estimate distinctValuesCount = estimateDistinctValuesCount(column, pushedDomain, pushedDomainEnforced, requestDefault, schemas);
        Optional<DoubleRange> range = estimateRange(column, pushedDomain, pushedDomainEnforced, requestDefault, schemas);
        Estimate dataSize = estimateDataSize(column, pushedDomain, pushedDomainEnforced, requestDefault, schemas, nullsFraction, rowCount);

        return ColumnStatistics.builder()
                .setNullsFraction(nullsFraction)
                .setDistinctValuesCount(distinctValuesCount)
                .setDataSize(dataSize)
                .setRange(range)
                .build();
    }

    private List<Schema<?>> getCandidateSchemas(OpenApiTableHandle table, OpenApiColumn column, Optional<HttpPath> selectedPath)
    {
        if (selectedPath.isPresent()) {
            return spec.getSelectColumnSchemas(table.getSchemaTableName(), selectedPath.get(), column);
        }
        List<Schema<?>> schemas = new ArrayList<>();
        for (HttpPath selectPath : table.getSelectPaths()) {
            List<Schema<?>> pathSchemas = spec.getSelectColumnSchemas(table.getSchemaTableName(), selectPath, column);
            if (pathSchemas.isEmpty()) {
                return List.of();
            }
            schemas.addAll(pathSchemas);
        }
        return schemas;
    }

    private static Estimate estimateNullsFraction(
            OpenApiTableHandle table,
            OpenApiColumn column,
            Domain pushedDomain,
            boolean pushedDomainEnforced,
            Object requestDefault,
            Optional<HttpPath> selectedPath)
    {
        if (pushedDomainEnforced && !pushedDomain.isNullAllowed()) {
            return Estimate.zero();
        }
        if (requestDefault != null) {
            return Estimate.zero();
        }
        if (selectedPath.isPresent()) {
            HttpPath httpPath = selectedPath.get();
            if (column.getResponseRequiredPaths().contains(httpPath) || column.getEntryKeyPaths().contains(httpPath)) {
                return Estimate.zero();
            }
            return Estimate.unknown();
        }
        if (column.isResponseRequired(table.getSelectPaths()) || column.getEntryKeyPaths().containsAll(table.getSelectPaths())) {
            return Estimate.zero();
        }
        return Estimate.unknown();
    }

    private static Estimate estimateDistinctValuesCount(
            OpenApiColumn column,
            Domain pushedDomain,
            boolean pushedDomainEnforced,
            Object requestDefault,
            List<Schema<?>> schemas)
    {
        OptionalLong schemaDistinct = getSchemaDistinctValuesCount(column.getType(), schemas);
        if (pushedDomainEnforced) {
            OptionalLong pushedDistinct = countDiscreteValues(pushedDomain);
            if (pushedDistinct.isPresent()) {
                long distinct = schemaDistinct.isPresent()
                        ? min(pushedDistinct.orElseThrow(), schemaDistinct.orElseThrow())
                        : pushedDistinct.orElseThrow();
                return Estimate.of((double) distinct);
            }
        }
        if (requestDefault != null) {
            return Estimate.of(1);
        }
        if (schemaDistinct.isPresent()) {
            return Estimate.of((double) schemaDistinct.orElseThrow());
        }
        if (column.getType().equals(BOOLEAN)) {
            return Estimate.of(2);
        }
        return Estimate.unknown();
    }

    private static OptionalLong getSchemaDistinctValuesCount(Type type, List<Schema<?>> schemas)
    {
        if (schemas.isEmpty()) {
            return OptionalLong.empty();
        }
        Set<Object> allowedValues = new HashSet<>();
        for (Schema<?> schema : schemas) {
            if (JsonTrinoConverter.isUnion(schema)) {
                return OptionalLong.empty();
            }
            if (schema.getConst() != null) {
                allowedValues.add(normalizeAllowedValue(type, schema.getConst()));
                continue;
            }
            if (schema.getEnum() == null) {
                return OptionalLong.empty();
            }
            for (Object value : schema.getEnum()) {
                if (value != null) {
                    allowedValues.add(normalizeAllowedValue(type, value));
                }
            }
        }
        if (allowedValues.isEmpty()) {
            return OptionalLong.empty();
        }
        long distinct = allowedValues.size();
        if (type.equals(BOOLEAN)) {
            distinct = min(distinct, 2);
        }
        return OptionalLong.of(distinct);
    }

    private static Object normalizeAllowedValue(Type type, Object value)
    {
        if (type.equals(REAL) && value instanceof Number number) {
            float floatValue = number.floatValue();
            if (Float.isFinite(floatValue)) {
                return floatValue == 0.0f ? 0.0f : floatValue;
            }
        }
        if (value instanceof BigDecimal decimal) {
            return decimal.stripTrailingZeros();
        }
        if (value instanceof Integer || value instanceof Long || value instanceof BigInteger) {
            return new BigDecimal(value.toString()).stripTrailingZeros();
        }
        if (value instanceof Number number) {
            double doubleValue = number.doubleValue();
            if (isFinite(doubleValue)) {
                return BigDecimal.valueOf(doubleValue).stripTrailingZeros();
            }
        }
        return value;
    }

    private static Optional<DoubleRange> estimateRange(
            OpenApiColumn column,
            Domain pushedDomain,
            boolean pushedDomainEnforced,
            Object requestDefault,
            List<Schema<?>> schemas)
    {
        Optional<DoubleRange> schemaRange = getSchemaRange(column.getType(), schemas);
        Optional<DoubleRange> constraintRange = getConstraintRange(column.getType(), pushedDomainEnforced ? pushedDomain : null, requestDefault);
        if (schemaRange.isPresent() && constraintRange.isPresent()) {
            double min = max(schemaRange.get().getMin(), constraintRange.get().getMin());
            double max = min(schemaRange.get().getMax(), constraintRange.get().getMax());
            if (min <= max) {
                return toFiniteOrHalfBoundedRange(min, max);
            }
            // the query filters outside the schema's declared bounds, so keep the filter's range
            return constraintRange;
        }
        return constraintRange.or(() -> schemaRange);
    }

    private static Optional<DoubleRange> getConstraintRange(Type type, Domain pushedDomain, Object requestDefault)
    {
        if (!type.isOrderable()) {
            return Optional.empty();
        }
        if (pushedDomain != null && !pushedDomain.getValues().isNone()) {
            Range span = pushedDomain.getValues().getRanges().getSpan();
            double low = NEGATIVE_INFINITY;
            if (!span.isLowUnbounded()) {
                OptionalDouble converted = StatsUtil.toStatsRepresentation(type, span.getLowBoundedValue());
                if (converted.isEmpty() || isNaN(converted.orElseThrow())) {
                    return Optional.empty();
                }
                low = converted.orElseThrow();
            }
            double high = POSITIVE_INFINITY;
            if (!span.isHighUnbounded()) {
                OptionalDouble converted = StatsUtil.toStatsRepresentation(type, span.getHighBoundedValue());
                if (converted.isEmpty() || isNaN(converted.orElseThrow())) {
                    return Optional.empty();
                }
                high = converted.orElseThrow();
            }
            return toFiniteOrHalfBoundedRange(low, high);
        }
        if (requestDefault != null) {
            OptionalDouble converted = StatsUtil.toStatsRepresentation(type, requestDefault);
            if (converted.isPresent() && isFinite(converted.orElseThrow())) {
                double value = converted.orElseThrow();
                return Optional.of(new DoubleRange(value, value));
            }
        }
        return Optional.empty();
    }

    private static Optional<DoubleRange> getSchemaRange(Type type, List<Schema<?>> schemas)
    {
        if (schemas.isEmpty()) {
            return Optional.empty();
        }
        Optional<DoubleRange> combined = Optional.empty();
        for (Schema<?> schema : schemas) {
            Optional<DoubleRange> range = getSingleSchemaRange(type, schema);
            if (range.isEmpty()) {
                return Optional.empty();
            }
            combined = combined.isEmpty()
                    ? range
                    : Optional.of(DoubleRange.union(combined.get(), range.get()));
        }
        return combined.flatMap(range -> toFiniteOrHalfBoundedRange(range.getMin(), range.getMax()));
    }

    private static Optional<DoubleRange> getSingleSchemaRange(Type type, Schema<?> schema)
    {
        if (JsonTrinoConverter.isJsonText(schema)) {
            return Optional.empty();
        }
        Optional<DoubleRange> allowedValuesRange = getAllowedValuesRange(type, schema);
        Optional<DoubleRange> boundsRange = getNumericBoundsRange(type, schema);
        if (allowedValuesRange.isPresent() && boundsRange.isPresent()) {
            double min = max(allowedValuesRange.get().getMin(), boundsRange.get().getMin());
            double max = min(allowedValuesRange.get().getMax(), boundsRange.get().getMax());
            return min <= max ? toFiniteOrHalfBoundedRange(min, max) : allowedValuesRange;
        }
        return allowedValuesRange.or(() -> boundsRange);
    }

    private static Optional<DoubleRange> getAllowedValuesRange(Type type, Schema<?> schema)
    {
        List<Object> values;
        if (schema.getConst() != null) {
            values = List.of(schema.getConst());
        }
        else if (schema.getEnum() != null) {
            values = schema.getEnum().stream()
                    .filter(Objects::nonNull)
                    .map(Object.class::cast)
                    .toList();
        }
        else {
            return Optional.empty();
        }
        if (values.isEmpty()) {
            return Optional.empty();
        }
        double min = POSITIVE_INFINITY;
        double max = NEGATIVE_INFINITY;
        for (Object value : values) {
            OptionalDouble converted = schemaValueToStatsDouble(type, schema, value);
            if (converted.isEmpty() || !isFinite(converted.orElseThrow())) {
                return Optional.empty();
            }
            double doubleValue = converted.orElseThrow();
            min = min(min, doubleValue);
            max = max(max, doubleValue);
        }
        return toFiniteOrHalfBoundedRange(min, max);
    }

    private static OptionalDouble schemaValueToStatsDouble(Type type, Schema<?> schema, Object value)
    {
        if (type.equals(BOOLEAN) && value instanceof Boolean booleanValue) {
            return OptionalDouble.of(booleanValue ? 1 : 0);
        }
        if (type.equals(REAL) && value instanceof Number number) {
            float floatValue = number.floatValue();
            return Float.isFinite(floatValue) ? OptionalDouble.of(floatValue) : OptionalDouble.empty();
        }
        if (isNumericType(type) && value instanceof Number number) {
            return OptionalDouble.of(number.doubleValue());
        }
        if (type.equals(DATE) && value instanceof String text) {
            try {
                return StatsUtil.toStatsRepresentation(DATE, (long) DateTimeConverter.parseDate(text, schema));
            }
            catch (TrinoException _) {
                return OptionalDouble.empty();
            }
        }
        if (type instanceof TimestampType timestampType && value instanceof String text) {
            try {
                return StatsUtil.toStatsRepresentation(timestampType, DateTimeConverter.parseTimestamp(text, timestampType, schema));
            }
            catch (TrinoException _) {
                return OptionalDouble.empty();
            }
        }
        return OptionalDouble.empty();
    }

    private static Optional<DoubleRange> getNumericBoundsRange(Type type, Schema<?> schema)
    {
        if (!isNumericType(type)) {
            return Optional.empty();
        }
        boolean isIntegral = type.equals(INTEGER) || type.equals(BIGINT);
        Optional<BigDecimal> lower = Stream.of(
                        Optional.ofNullable(schema.getMinimum())
                                .map(min -> boundLower(min, TRUE.equals(schema.getExclusiveMinimum()), isIntegral)),
                        Optional.ofNullable(schema.getExclusiveMinimumValue())
                                .map(min -> boundLower(min, true, isIntegral)))
                .flatMap(Optional::stream)
                .max(BigDecimal::compareTo);
        Optional<BigDecimal> upper = Stream.of(
                        Optional.ofNullable(schema.getMaximum())
                                .map(max -> boundUpper(max, TRUE.equals(schema.getExclusiveMaximum()), isIntegral)),
                        Optional.ofNullable(schema.getExclusiveMaximumValue())
                                .map(max -> boundUpper(max, true, isIntegral)))
                .flatMap(Optional::stream)
                .min(BigDecimal::compareTo);
        if (lower.isEmpty() && upper.isEmpty()) {
            return Optional.empty();
        }
        if (type.equals(INTEGER)) {
            BigDecimal minInt = BigDecimal.valueOf(Integer.MIN_VALUE);
            BigDecimal maxInt = BigDecimal.valueOf(Integer.MAX_VALUE);
            if ((lower.isPresent() && lower.get().compareTo(maxInt) > 0) || (upper.isPresent() && upper.get().compareTo(minInt) < 0)) {
                return Optional.empty();
            }
            lower = lower.map(value -> value.max(minInt));
            upper = upper.map(value -> value.min(maxInt));
        }
        else if (type.equals(BIGINT)) {
            BigDecimal minLong = BigDecimal.valueOf(Long.MIN_VALUE);
            BigDecimal maxLong = BigDecimal.valueOf(Long.MAX_VALUE);
            if ((lower.isPresent() && lower.get().compareTo(maxLong) > 0) || (upper.isPresent() && upper.get().compareTo(minLong) < 0)) {
                return Optional.empty();
            }
            lower = lower.map(value -> value.max(minLong));
            upper = upper.map(value -> value.min(maxLong));
        }
        double low = toStatsBound(type, lower, NEGATIVE_INFINITY);
        double high = toStatsBound(type, upper, POSITIVE_INFINITY);
        if (low > high) {
            return Optional.empty();
        }
        return toFiniteOrHalfBoundedRange(low, high);
    }

    private static double toStatsBound(Type type, Optional<BigDecimal> bound, double unbounded)
    {
        if (bound.isEmpty()) {
            return unbounded;
        }
        if (type.equals(REAL)) {
            float floatValue = bound.get().floatValue();
            return Float.isFinite(floatValue) ? floatValue : unbounded;
        }
        double doubleValue = bound.get().doubleValue();
        return isFinite(doubleValue) ? doubleValue : unbounded;
    }

    private static BigDecimal boundLower(BigDecimal value, boolean exclusive, boolean isIntegral)
    {
        if (!isIntegral) {
            return value;
        }
        return exclusive ? value.setScale(0, FLOOR).add(ONE) : value.setScale(0, CEILING);
    }

    private static BigDecimal boundUpper(BigDecimal value, boolean exclusive, boolean isIntegral)
    {
        if (!isIntegral) {
            return value;
        }
        return exclusive ? value.setScale(0, CEILING).subtract(ONE) : value.setScale(0, FLOOR);
    }

    private static boolean isNumericType(Type type)
    {
        return type.equals(INTEGER)
                || type.equals(BIGINT)
                || type.equals(REAL)
                || type.equals(DOUBLE)
                || type instanceof DecimalType;
    }

    private static Optional<DoubleRange> toFiniteOrHalfBoundedRange(double low, double high)
    {
        if (isNaN(low) || isNaN(high) || low > high) {
            return Optional.empty();
        }
        if (!isFinite(low) && !isFinite(high)) {
            return Optional.empty();
        }
        return Optional.of(new DoubleRange(low, high));
    }

    private static Estimate estimateDataSize(
            OpenApiColumn column,
            Domain pushedDomain,
            boolean pushedDomainEnforced,
            Object requestDefault,
            List<Schema<?>> schemas,
            Estimate nullsFraction,
            Estimate rowCount)
    {
        if (rowCount.isUnknown() || !(column.getType() instanceof VarcharType)) {
            return Estimate.unknown();
        }
        Optional<Slice> constantValue = getConstantVarcharValue(pushedDomain, pushedDomainEnforced, requestDefault, schemas);
        if (constantValue.isEmpty() || nullsFraction.isUnknown()) {
            return Estimate.unknown();
        }
        double nonNullRows = rowCount.getValue() * (1.0 - nullsFraction.getValue());
        return Estimate.of(nonNullRows * constantValue.get().length());
    }

    private static Optional<Slice> getConstantVarcharValue(
            Domain pushedDomain,
            boolean pushedDomainEnforced,
            Object requestDefault,
            List<Schema<?>> schemas)
    {
        if (pushedDomainEnforced && pushedDomain.isSingleValue()) {
            return Optional.of((Slice) pushedDomain.getSingleValue());
        }
        if (requestDefault instanceof Slice slice) {
            return Optional.of(slice);
        }
        if (!schemas.isEmpty()) {
            Set<String> constTexts = new HashSet<>();
            for (Schema<?> schema : schemas) {
                if (JsonTrinoConverter.isJsonText(schema) || !(schema.getConst() instanceof String text)) {
                    return Optional.empty();
                }
                constTexts.add(text);
            }
            if (constTexts.size() == 1) {
                return Optional.of(utf8Slice(constTexts.iterator().next()));
            }
        }
        return Optional.empty();
    }

    private static OptionalLong countFilterCombinations(List<OpenApiColumn> columns, HttpPath httpPath, Map<ColumnHandle, Domain> pushedDomains)
    {
        long combinations = 1;
        for (OpenApiColumn column : columns) {
            if (!isSentByPath(column, httpPath)) {
                continue;
            }
            Domain domain = pushedDomains.get(column.getHandle());
            if (domain == null) {
                continue;
            }
            OptionalLong count = countDiscreteValues(domain);
            if (count.isEmpty()) {
                return OptionalLong.empty();
            }
            combinations = LongMath.saturatedMultiply(combinations, count.orElseThrow());
        }
        return OptionalLong.of(combinations);
    }

    private static OptionalLong countDiscreteValues(Domain domain)
    {
        if (domain.getValues().isNone()) {
            return OptionalLong.of(0);
        }
        if (domain.getValues().isDiscreteSet()) {
            return OptionalLong.of(domain.getValues().getDiscreteSet().size());
        }
        if (!domain.getType().isOrderable()) {
            return OptionalLong.empty();
        }
        List<Range> ranges = domain.getValues().getRanges().getOrderedRanges();
        if (ranges.stream().allMatch(Range::isSingleValue)) {
            return OptionalLong.of(ranges.size());
        }
        return OptionalLong.empty();
    }

    private static boolean isParameter(OpenApiColumn column)
    {
        return !column.getRequiresPredicate().isEmpty() || !column.getOptionalPredicate().isEmpty();
    }

    private static boolean isSentByPath(OpenApiColumn column, HttpPath httpPath)
    {
        return column.getRequiresPredicate().containsKey(httpPath) || column.getOptionalPredicate().containsKey(httpPath);
    }

    private static final class ProbeKey
    {
        private static final int INSTANCE_SIZE = SizeOf.instanceSize(ProbeKey.class);

        private final String queryId;
        private final SchemaTableName tableName;
        private final TupleDomain<ColumnHandle> constraint;
        private final long retainedSizeInBytes;

        private ProbeKey(String queryId, SchemaTableName tableName, TupleDomain<ColumnHandle> constraint, long retainedSizeInBytes)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
            this.tableName = requireNonNull(tableName, "tableName is null");
            this.constraint = requireNonNull(constraint, "constraint is null");
            this.retainedSizeInBytes = retainedSizeInBytes;
        }

        static ProbeKey create(String queryId, SchemaTableName tableName, TupleDomain<ColumnHandle> constraint)
        {
            long retainedSize = INSTANCE_SIZE
                    + SizeOf.estimatedSizeOf(queryId)
                    + tableName.getRetainedSizeInBytes()
                    + constraint.getRetainedSizeInBytes(column -> ((OpenApiColumnHandle) column).getRetainedSizeInBytes());
            return new ProbeKey(queryId, tableName, constraint, retainedSize);
        }

        long retainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }

        int weight()
        {
            return toIntExact(min(retainedSizeInBytes, MAX_PROBE_CACHE_BYTES));
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            ProbeKey that = (ProbeKey) o;
            return queryId.equals(that.queryId)
                    && tableName.equals(that.tableName)
                    && constraint.equals(that.constraint);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(queryId, tableName, constraint);
        }
    }
}
