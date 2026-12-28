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

import com.google.common.collect.Iterables;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorRecordSetProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.InMemoryRecordSet;
import io.trino.spi.connector.RecordSet;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toList;
import static pl.net.was.OpenApiSessionProperties.isHttpCacheEnabled;

public class OpenApiRecordSetProvider
        implements ConnectorRecordSetProvider
{
    private final OpenApiClient client;
    private final OpenApiSpec spec;

    @Inject
    public OpenApiRecordSetProvider(OpenApiClient client, OpenApiSpec spec)
    {
        this.client = client;
        this.spec = spec;
    }

    @Override
    public RecordSet getRecordSet(
            ConnectorTransactionHandle connectorTransactionHandle,
            ConnectorSession connectorSession,
            ConnectorSplit connectorSplit,
            ConnectorTableHandle table,
            List<? extends ColumnHandle> list)
    {
        spec.checkSameSpec((OpenApiTableHandle) table);
        List<OpenApiColumnHandle> columnHandles = list.stream()
                .map(c -> (OpenApiColumnHandle) c)
                .toList();
        List<OpenApiColumn> tableColumns = spec.getTables().get(((OpenApiTableHandle) table).getSchemaTableName().getTableName());
        Map<String, Integer> tableColumnIndexes = getColumnIndexes(tableColumns);
        List<Function<List<?>, Object>> extractors = columnHandles.stream()
                .map(column -> createExtractor(column, tableColumns, tableColumnIndexes))
                .toList();

        OpenApiSplit split = (OpenApiSplit) connectorSplit;
        Iterable<List<?>> rows = client.getRows(connectorSession, split, !isHttpCacheEnabled(connectorSession));
        Iterable<List<?>> mappedRows = Iterables.transform(rows, row -> extractors
                .stream()
                .map(extractor -> extractor.apply(row))
                .collect(toList()));

        List<Type> mappedTypes = columnHandles.stream()
                .map(OpenApiColumnHandle::getType)
                .toList();
        return new InMemoryRecordSet(mappedTypes, mappedRows);
    }

    private static Map<String, Integer> getColumnIndexes(List<OpenApiColumn> columns)
    {
        // rows have values of all the table's columns, in the order of the table's columns
        return IntStream.range(0, columns.size())
                .boxed()
                .collect(toImmutableMap(index -> columns.get(index).getName(), identity()));
    }

    private static Function<List<?>, Object> createExtractor(
            OpenApiColumnHandle column,
            List<OpenApiColumn> tableColumns,
            Map<String, Integer> tableColumnIndexes)
    {
        Integer baseIndex = tableColumnIndexes.get(column.getName());
        checkState(baseIndex != null, "Unknown column: %s", column.getName());
        Type currentType = tableColumns.get(baseIndex).getType();
        if (!column.isDereferenced()) {
            checkState(currentType.equals(column.getType()), "Unknown column: %s", column.getName());
            return row -> row.get(baseIndex);
        }
        List<String> dereferenceNames = column.getDereferenceNames();
        int[] fieldIndexes = new int[dereferenceNames.size()];
        Type[] fieldTypes = new Type[dereferenceNames.size()];
        for (int depth = 0; depth < dereferenceNames.size(); depth++) {
            checkState(currentType instanceof RowType, "Column %s is not a row type", column.getName());
            List<RowType.Field> fields = ((RowType) currentType).getFields();
            String fieldName = dereferenceNames.get(depth);
            int fieldIndex = findFieldIndex(fields, fieldName);
            checkState(fieldIndex >= 0, "Unknown field %s in %s", fieldName, column.getFieldPath());
            fieldIndexes[depth] = fieldIndex;
            currentType = fields.get(fieldIndex).getType();
            fieldTypes[depth] = currentType;
        }
        checkState(currentType.equals(column.getType()), "Unexpected type %s for %s", column.getType(), column.getFieldPath());
        return row -> extractNestedField(row.get(baseIndex), fieldIndexes, fieldTypes);
    }

    private static int findFieldIndex(List<RowType.Field> fields, String fieldName)
    {
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).getName().filter(fieldName::equals).isPresent()) {
                return i;
            }
        }
        return -1;
    }

    private static Object extractNestedField(Object value, int[] fieldIndexes, Type[] fieldTypes)
    {
        Object current = value;
        for (int depth = 0; depth < fieldIndexes.length; depth++) {
            if (current == null) {
                return null;
            }
            SqlRow sqlRow = (SqlRow) current;
            Block fieldBlock = sqlRow.getRawFieldBlock(fieldIndexes[depth]);
            current = readRecordValue(fieldBlock, sqlRow.getRawIndex(), fieldTypes[depth]);
        }
        return current;
    }

    private static Object readRecordValue(Block block, int position, Type type)
    {
        if (block.isNull(position)) {
            return null;
        }
        Class<?> javaType = type.getJavaType();
        if (javaType == boolean.class) {
            return type.getBoolean(block, position);
        }
        if (javaType == long.class) {
            return type.getLong(block, position);
        }
        if (javaType == double.class) {
            return type.getDouble(block, position);
        }
        if (javaType == Slice.class) {
            return type.getSlice(block, position);
        }
        return type.getObject(block, position);
    }
}
