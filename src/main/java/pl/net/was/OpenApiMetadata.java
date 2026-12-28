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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.FieldDereference;
import io.trino.spi.expression.Variable;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.base.projection.ApplyProjectionUtil.extractSupportedProjectedColumns;
import static io.trino.plugin.base.projection.ApplyProjectionUtil.replaceWithNewVariables;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.connector.RowChangeParadigm.CHANGE_ONLY_UPDATED_COLUMNS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static java.util.function.UnaryOperator.identity;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toMap;
import static pl.net.was.OpenApiSpec.ROW_ID;

public class OpenApiMetadata
        implements ConnectorMetadata
{
    private final OpenApiSpec spec;
    private final OpenApiTableStatistics tableStatistics;
    private final int domainExpansionLimit;

    @Inject
    public OpenApiMetadata(OpenApiSpec spec, OpenApiClient client, OpenApiConfig config)
    {
        this.spec = spec;
        this.tableStatistics = new OpenApiTableStatistics(spec, client, config.getProbeLimit());
        this.domainExpansionLimit = config.getDomainExpansionLimit();
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession connectorSession)
    {
        return spec.getSchemaNames().stream()
                .sorted()
                .toList();
    }

    @Override
    public ConnectorTableHandle getTableHandle(
            ConnectorSession connectorSession,
            SchemaTableName schemaTableName,
            Optional<ConnectorTableVersion> startVersion,
            Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            throw new TrinoException(StandardErrorCode.NOT_SUPPORTED, "This connector does not support versioned tables");
        }
        // the engine decides what a missing table means for the statement, so it must not fail here
        if (!spec.getSchemaTableNames().contains(schemaTableName)) {
            return null;
        }
        return spec.getTableHandle(schemaTableName);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(
            ConnectorSession connectorSession,
            ConnectorTableHandle connectorTableHandle)
    {
        return getTableMetadata(connectorTableHandle);
    }

    public ConnectorTableMetadata getTableMetadata(ConnectorTableHandle connectorTableHandle)
    {
        OpenApiTableHandle tableHandle = (OpenApiTableHandle) connectorTableHandle;
        SchemaTableName schemaTableName = tableHandle.getSchemaTableName();
        List<OpenApiColumn> columns = spec.getTables().get(schemaTableName.getTableName());
        if (columns == null) {
            throw new TableNotFoundException(schemaTableName);
        }
        return new ConnectorTableMetadata(schemaTableName, columns.stream().map(OpenApiColumn::getMetadata).toList());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        return spec.getSchemaTableNames().stream()
                .filter(table -> schemaName.isEmpty() || table.getSchemaName().equals(schemaName.get()))
                .collect(toList());
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(
            ConnectorSession connectorSession,
            ConnectorTableHandle connectorTableHandle)
    {
        OpenApiTableHandle tableHandle = (OpenApiTableHandle) connectorTableHandle;
        return spec.getTables().get(tableHandle.getSchemaTableName().getTableName()).stream()
                .collect(toMap(OpenApiColumn::getName, OpenApiColumn::getHandle));
    }

    public Map<String, OpenApiColumnHandle> getColumnHandles(ConnectorTableHandle connectorTableHandle)
    {
        OpenApiTableHandle tableHandle = (OpenApiTableHandle) connectorTableHandle;
        return spec.getTables().get(tableHandle.getSchemaTableName().getTableName()).stream()
                .collect(toMap(OpenApiColumn::getName, OpenApiColumn::getHandle));
    }

    public Map<String, OpenApiColumn> getColumns(ConnectorTableHandle connectorTableHandle)
    {
        OpenApiTableHandle tableHandle = (OpenApiTableHandle) connectorTableHandle;
        return spec.getTables().get(tableHandle.getSchemaTableName().getTableName()).stream()
                .collect(toMap(OpenApiColumn::getName, identity()));
    }

    @Override
    public ColumnMetadata getColumnMetadata(
            ConnectorSession connectorSession,
            ConnectorTableHandle connectorTableHandle,
            ColumnHandle columnHandle)
    {
        OpenApiColumnHandle handle = (OpenApiColumnHandle) columnHandle;
        return new ColumnMetadata(handle.getFieldPath(), handle.getType());
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(
            ConnectorSession session,
            Optional<String> schemaName,
            UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<SchemaTableName, List<OpenApiColumn>> tables = spec.getSchemaTableNames().stream()
                .filter(table -> schemaName.isEmpty() || table.getSchemaName().equals(schemaName.get()))
                .collect(toImmutableMap(identity(), table -> spec.getTables().get(table.getTableName())));
        return relationFilter.apply(tables.keySet()).stream()
                .map(table -> RelationColumnsMetadata.forTable(
                        table,
                        tables.get(table).stream().map(OpenApiColumn::getMetadata).toList()))
                .iterator();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return tableStatistics.getTableStatistics(session, (OpenApiTableHandle) tableHandle);
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
            ConnectorSession session,
            ConnectorTableHandle table,
            Constraint constraint)
    {
        OpenApiTableHandle openApiTable = (OpenApiTableHandle) table;
        if (openApiTable.getLimit().isPresent()) {
            // the limit applies to rows before this filter, so sending the filter in requests would change the results
            return Optional.empty();
        }
        return openApiTable.applyFilter(constraint, getColumns(table), domainExpansionLimit);
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        OpenApiTableHandle openApiTable = (OpenApiTableHandle) table;
        boolean hasSortableNestedField = spec.getPaginations(openApiTable.getSchemaTableName()).values().stream()
                .flatMap(pagination -> pagination.sorting().stream())
                .flatMap(sorting -> sorting.sortValues().keySet().stream())
                .anyMatch(field -> field.contains("."));
        if (!hasSortableNestedField) {
            return Optional.empty();
        }

        Map<String, OpenApiColumn> columns = getColumns(table);
        Map<ConnectorExpression, Variable> newVariables = new LinkedHashMap<>();
        Map<String, Assignment> newAssignments = new LinkedHashMap<>();
        Set<String> usedVariableNames = new HashSet<>(assignments.keySet());
        boolean pushedDereference = false;

        for (ConnectorExpression projection : projections) {
            for (ConnectorExpression extracted : extractSupportedProjectedColumns(projection)) {
                if (extracted instanceof Variable variable) {
                    newVariables.put(variable, variable);
                    newAssignments.putIfAbsent(variable.getName(), new Assignment(variable.getName(), assignments.get(variable.getName()), variable.getType()));
                    continue;
                }
                Optional<ResolvedDereference> resolved = resolveDereference(extracted, assignments, columns);
                if (resolved.isPresent()) {
                    Variable existing = newVariables.get(extracted);
                    if (existing == null) {
                        OpenApiColumnHandle dereferencedHandle = resolved.get().handle();
                        String variableName = uniqueVariableName(dereferencedHandle.getFieldPath(), usedVariableNames);
                        Variable newVariable = new Variable(variableName, dereferencedHandle.getType());
                        newVariables.put(extracted, newVariable);
                        newAssignments.put(variableName, new Assignment(variableName, dereferencedHandle, dereferencedHandle.getType()));
                    }
                    pushedDereference = true;
                    continue;
                }
                Variable root = getRootVariable(extracted);
                if (root != null && assignments.containsKey(root.getName())) {
                    newVariables.putIfAbsent(root, root);
                    newAssignments.putIfAbsent(root.getName(), new Assignment(root.getName(), assignments.get(root.getName()), root.getType()));
                }
            }
        }
        if (!pushedDereference) {
            return Optional.empty();
        }

        List<ConnectorExpression> newProjections = projections.stream()
                .map(projection -> replaceWithNewVariables(projection, newVariables))
                .toList();
        return Optional.of(new ProjectionApplicationResult<>(
                openApiTable,
                newProjections,
                ImmutableList.copyOf(newAssignments.values()),
                false));
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(
            ConnectorSession session,
            ConnectorTableHandle table,
            long limit)
    {
        // Trino pushes a limit only into a scan without a remaining filter, so every row read from the server is returned,
        // and pagination can stop once the limit is reached
        OpenApiTableHandle openApiTable = (OpenApiTableHandle) table;
        if (openApiTable.getLimit().isPresent() && openApiTable.getLimit().orElseThrow() <= limit) {
            return Optional.empty();
        }
        // every split reads up to the limit, and the last page can have more rows than needed, so Trino must still apply it
        return Optional.of(new LimitApplicationResult<>(openApiTable.cloneWithLimit(limit), false, false));
    }

    @Override
    public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
            ConnectorSession session,
            ConnectorTableHandle table,
            long topNCount,
            List<SortItem> sortItems,
            Map<String, ColumnHandle> assignments)
    {
        // like with applyLimit, Trino pushes a TopN only into a scan without a remaining filter
        OpenApiTableHandle openApiTable = (OpenApiTableHandle) table;
        if (openApiTable.getLimit().isPresent() || sortItems.isEmpty()) {
            return Optional.empty();
        }
        Map<String, OpenApiColumn> columns = getColumns(table);
        List<ResolvedSortItem> resolvedSortItems = new ArrayList<>(sortItems.size());
        for (SortItem sortItem : sortItems) {
            ColumnHandle rawHandle = assignments.get(sortItem.getName());
            if (!(rawHandle instanceof OpenApiColumnHandle handle)) {
                return Optional.empty();
            }
            OpenApiColumn baseColumn = columns.get(handle.getName());
            if (baseColumn == null) {
                return Optional.empty();
            }
            String sourceFieldPath = handle.isDereferenced()
                    ? baseColumn.getSourceName() + "." + String.join(".", handle.getDereferenceNames())
                    : baseColumn.getSourceName();
            resolvedSortItems.add(new ResolvedSortItem(handle, baseColumn, sourceFieldPath, sortItem.getSortOrder()));
        }

        Map<HttpPath, Pagination> paginations = spec.getPaginations(openApiTable.getSchemaTableName());
        List<Map.Entry<HttpPath, Sorting>> matchingSortings = openApiTable.getSelectPaths().stream()
                .flatMap(httpPath -> paginations.getOrDefault(httpPath, Pagination.none()).sorting().stream()
                        .filter(sorting -> canSort(openApiTable.getSchemaTableName(), httpPath, sorting, resolvedSortItems, columns.values()))
                        .map(sorting -> Map.entry(httpPath, sorting)))
                .toList();
        if (matchingSortings.isEmpty()) {
            return Optional.empty();
        }
        // rows contain values of request parameters, so sending the sort parameters would change values of their columns
        Set<String> sortParams = matchingSortings.stream()
                .flatMap(entry -> entry.getValue().parameterNames())
                .collect(toImmutableSet());
        boolean readsSortParams = assignments.values().stream()
                .map(OpenApiColumnHandle.class::cast)
                .filter(handle -> !handle.isDereferenced())
                .map(handle -> columns.get(handle.getName()))
                .filter(assignedColumn -> assignedColumn != null && isRequestParameter(assignedColumn))
                .anyMatch(assignedColumn -> sortParams.contains(assignedColumn.getSourceName())
                        || assignedColumn.getParameterNames().values().stream().anyMatch(sortParams::contains));
        if (readsSortParams) {
            return Optional.empty();
        }

        List<SortItem> pushedSortItems = resolvedSortItems.stream()
                .map(item -> new SortItem(item.handle().getFieldPath(), item.sortOrder()))
                .collect(toImmutableList());
        // every split reads up to the limit, and the last page can have more rows than needed, so Trino must still apply it
        return Optional.of(new TopNApplicationResult<>(
                openApiTable.cloneWithTopN(pushedSortItems, topNCount),
                false,
                false));
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ColumnHandle> columns,
            RetryMode retryMode)
    {
        if (retryMode != RetryMode.NO_RETRIES) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support query retries");
        }
        return new OpenApiOutputTableHandle(
                (OpenApiTableHandle) tableHandle,
                columns.stream()
                        .map(OpenApiColumnHandle.class::cast)
                        .collect(toImmutableList()),
                ImmutableMap.of());
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        return Optional.empty();
    }

    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return CHANGE_ONLY_UPDATED_COLUMNS;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(
            ConnectorSession session,
            ConnectorTableHandle tableHandle)
    {
        OpenApiTableHandle table = (OpenApiTableHandle) tableHandle;
        // tables have the row ID column only when they have operations for UPDATE or DELETE
        table.checkHasPaths("UPDATE or DELETE", ImmutableList.<HttpPath>builder()
                .addAll(table.getUpdatePaths())
                .addAll(table.getDeletePaths())
                .build());
        Map<String, OpenApiColumnHandle> columns = getColumnHandles(table);
        return columns.values().stream()
                .filter(column -> column.getName().equals(ROW_ID))
                .findFirst()
                .orElseThrow(() -> new TrinoException(NOT_SUPPORTED, MODIFYING_ROWS_MESSAGE));
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
            RetryMode retryMode)
    {
        if (retryMode != RetryMode.NO_RETRIES) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support query retries");
        }
        OpenApiTableHandle table = (OpenApiTableHandle) tableHandle;
        // merge pages include values for all visible columns
        List<OpenApiColumnHandle> dataColumns = spec.getTables().get(table.getSchemaTableName().getTableName()).stream()
                .filter(column -> !column.getMetadata().isHidden())
                .map(OpenApiColumn::getHandle)
                .collect(toImmutableList());
        // the row change paradigm makes merge pages include values of all columns, not only the updated ones,
        // so the updated columns are known only from the merge cases
        return new OpenApiOutputTableHandle(
                table,
                dataColumns,
                updateCaseColumns.entrySet().stream()
                        .collect(toImmutableMap(
                                Map.Entry::getKey,
                                entry -> entry.getValue().stream()
                                        .map(OpenApiColumnHandle.class::cast)
                                        .collect(toImmutableSet()))));
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle tableHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        return Optional.empty();
    }

    static boolean isOrderedLikeTrino(Type type)
    {
        return type.equals(BOOLEAN)
                || type.equals(INTEGER)
                || type.equals(BIGINT)
                || type.equals(REAL)
                || type.equals(DOUBLE)
                || type instanceof DecimalType
                || type.equals(DATE)
                || type instanceof TimestampType;
    }

    static boolean isStringArrayType(Type type)
    {
        return type instanceof ArrayType arrayType && arrayType.getElementType() instanceof VarcharType;
    }

    static boolean isSupportedSortParamType(Type type)
    {
        return type instanceof VarcharType
                || type.equals(BOOLEAN)
                || type.equals(INTEGER)
                || type.equals(BIGINT);
    }

    private boolean canSort(
            SchemaTableName tableName,
            HttpPath httpPath,
            Sorting sorting,
            List<ResolvedSortItem> sortItems,
            Collection<OpenApiColumn> columns)
    {
        Optional<OpenApiColumn> sortParamColumn = findParameterColumn(columns, httpPath, sorting.sortParam());
        if (sortParamColumn.isEmpty()) {
            return false;
        }
        boolean isArraySortParam = isStringArrayType(sortParamColumn.get().getType());
        if (isArraySortParam && sorting.directionParam().isPresent()) {
            return false;
        }
        if (!isArraySortParam && !isSupportedSortParamType(sortParamColumn.get().getType())) {
            return false;
        }
        if (sortItems.size() > 1 && !sorting.supportsMultipleColumns(isArraySortParam)) {
            return false;
        }
        if (sortItems.size() > 1 && !isArraySortParam && !(sortParamColumn.get().getType() instanceof VarcharType)) {
            return false;
        }
        if (sorting.directionParam().isPresent()) {
            Optional<OpenApiColumn> directionParamColumn = findParameterColumn(columns, httpPath, sorting.directionParam().get());
            if (directionParamColumn.isEmpty() || !isSupportedSortParamType(directionParamColumn.get().getType())) {
                return false;
            }
            String directionValue = sorting.directionValue(sortItems.getFirst().sortOrder().isAscending());
            if (!canFormatSortParamValue(directionParamColumn.get().getType(), directionValue)) {
                return false;
            }
        }
        for (ResolvedSortItem sortItem : sortItems) {
            boolean ascending = sortItem.sortOrder().isAscending();
            boolean nullsFirst = sortItem.sortOrder().isNullsFirst();
            Optional<String> sortValue = sorting.sortValue(sortItem.sourceFieldPath(), ascending);
            if (sortValue.isEmpty()) {
                return false;
            }
            if (!isArraySortParam && sortItems.size() == 1 && !canFormatSortParamValue(sortParamColumn.get().getType(), sortValue.get())) {
                return false;
            }
            // servers often sort text ignoring case or using a locale collation, while Trino compares code points
            if (!isOrderedLikeTrino(sortItem.handle().getType()) && !sorting.isBinaryOrdered(sortItem.sourceFieldPath())) {
                return false;
            }
            // the server might place nulls differently than NULLS FIRST or NULLS LAST in the query
            boolean nonNull = spec.isResponseFieldRequired(tableName, httpPath, sortItem.baseColumn(), sortItem.handle().getDereferenceNames());
            if (!nonNull && !sorting.supportsNullsOrder(sortItem.sourceFieldPath(), ascending, nullsFirst)) {
                return false;
            }
        }
        return true;
    }

    private static boolean canFormatSortParamValue(Type type, String rawValue)
    {
        if (type instanceof VarcharType) {
            return true;
        }
        if (type.equals(BOOLEAN)) {
            return "true".equalsIgnoreCase(rawValue) || "false".equalsIgnoreCase(rawValue);
        }
        if (type.equals(INTEGER)) {
            try {
                Integer.parseInt(rawValue);
                return true;
            }
            catch (NumberFormatException _) {
                return false;
            }
        }
        if (type.equals(BIGINT)) {
            try {
                Long.parseLong(rawValue);
                return true;
            }
            catch (NumberFormatException _) {
                return false;
            }
        }
        return false;
    }

    private static Optional<OpenApiColumn> findParameterColumn(Collection<OpenApiColumn> columns, HttpPath httpPath, String parameterName)
    {
        return columns.stream()
                .filter(column -> isParameterForPath(column, httpPath) && parameterName.equals(column.getParameterName(httpPath)))
                .findFirst();
    }

    private static boolean isParameterForPath(OpenApiColumn column, HttpPath httpPath)
    {
        return column.getRequiresPredicate().containsKey(httpPath) || column.getOptionalPredicate().containsKey(httpPath);
    }

    private static boolean isRequestParameter(OpenApiColumn column)
    {
        return !column.getRequiresPredicate().isEmpty() || !column.getOptionalPredicate().isEmpty();
    }

    private static Optional<ResolvedDereference> resolveDereference(
            ConnectorExpression expression,
            Map<String, ColumnHandle> assignments,
            Map<String, OpenApiColumn> columns)
    {
        List<Integer> fieldIndices = new ArrayList<>();
        ConnectorExpression current = expression;
        while (current instanceof FieldDereference dereference) {
            fieldIndices.add(dereference.getField());
            current = dereference.getTarget();
        }
        if (fieldIndices.isEmpty() || !(current instanceof Variable variable)) {
            return Optional.empty();
        }
        if (!(assignments.get(variable.getName()) instanceof OpenApiColumnHandle baseHandle)) {
            return Optional.empty();
        }
        OpenApiColumn baseColumn = columns.get(baseHandle.getName());
        if (baseColumn == null) {
            return Optional.empty();
        }
        Collections.reverse(fieldIndices);
        Type currentType = baseHandle.getType();
        List<String> dereferenceNames = new ArrayList<>(baseHandle.getDereferenceNames());
        for (int fieldIndex : fieldIndices) {
            if (!(currentType instanceof RowType rowType) || fieldIndex < 0 || fieldIndex >= rowType.getFields().size()) {
                return Optional.empty();
            }
            RowType.Field field = rowType.getFields().get(fieldIndex);
            if (field.getName().isEmpty()) {
                return Optional.empty();
            }
            dereferenceNames.add(field.getName().get());
            currentType = field.getType();
        }
        OpenApiColumnHandle dereferencedHandle = new OpenApiColumnHandle(baseHandle.getName(), currentType, dereferenceNames);
        String sourceFieldPath = baseColumn.getSourceName() + "." + String.join(".", dereferenceNames);
        return Optional.of(new ResolvedDereference(dereferencedHandle, sourceFieldPath));
    }

    private static Variable getRootVariable(ConnectorExpression expression)
    {
        ConnectorExpression current = expression;
        while (current instanceof FieldDereference dereference) {
            current = dereference.getTarget();
        }
        return current instanceof Variable variable ? variable : null;
    }

    private static String uniqueVariableName(String baseName, Set<String> usedVariableNames)
    {
        String candidate = baseName;
        int suffix = 1;
        while (!usedVariableNames.add(candidate)) {
            candidate = baseName + "_" + suffix;
            suffix++;
        }
        return candidate;
    }

    private record ResolvedDereference(OpenApiColumnHandle handle, String sourceFieldPath) {}

    private record ResolvedSortItem(
            OpenApiColumnHandle handle,
            OpenApiColumn baseColumn,
            String sourceFieldPath,
            SortOrder sortOrder) {}
}
