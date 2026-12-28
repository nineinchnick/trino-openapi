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

import com.google.common.collect.ImmutableMap;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Request parameters that make the server sort results by one or more columns, so reading only the first pages returns the top rows.
 *
 * @param sortValues sort configuration by response field path (dot-separated for nested object fields)
 */
public record Sorting(
        String sortParam,
        Map<String, SortField> sortValues,
        Optional<String> directionParam,
        Optional<String> ascendingValue,
        Optional<String> descendingValue,
        Optional<String> sortSeparator,
        Optional<NullsOrder> nullsOrder)
{
    public enum NullsOrder
    {
        FIRST,
        LAST,
        SMALLEST,
        LARGEST;

        public boolean isNullsFirst(boolean ascending)
        {
            return switch (this) {
                case FIRST -> true;
                case LAST -> false;
                case SMALLEST -> ascending;
                case LARGEST -> !ascending;
            };
        }
    }

    public Sorting
    {
        requireNonNull(sortParam, "sortParam is null");
        checkArgument(sortValues != null && !sortValues.isEmpty(), "sortValues are required with sortParam");
        requireNonNull(directionParam, "directionParam is null");
        requireNonNull(ascendingValue, "ascendingValue is null");
        requireNonNull(descendingValue, "descendingValue is null");
        requireNonNull(sortSeparator, "sortSeparator is null");
        requireNonNull(nullsOrder, "nullsOrder is null");
        if (directionParam.isPresent()) {
            checkArgument(!directionParam.get().equals(sortParam), "directionParam must be different from sortParam");
            checkArgument(ascendingValue.isPresent(), "ascendingValue is required with directionParam");
            checkArgument(descendingValue.isPresent(), "descendingValue is required with directionParam");
            checkArgument(sortSeparator.isEmpty(), "sortSeparator can't be used with directionParam");
            sortValues.forEach((field, sortField) -> {
                checkArgument(sortField.value().isPresent(), "Invalid value of sortValues for %s: value is required with directionParam", field);
                checkArgument(
                        sortField.ascendingValue().isEmpty() && sortField.descendingValue().isEmpty(),
                        "Invalid value of sortValues for %s: ascendingValue and descendingValue can't be used with directionParam",
                        field);
            });
        }
        else {
            checkArgument(ascendingValue.isEmpty() && descendingValue.isEmpty(), "directionParam is required with ascendingValue and descendingValue");
            checkArgument(sortSeparator.map(separator -> !separator.isEmpty()).orElse(true), "sortSeparator must not be empty");
            sortValues.forEach((field, sortField) -> {
                checkArgument(sortField.value().isEmpty(), "Invalid value of sortValues for %s: value requires directionParam", field);
                checkArgument(
                        sortField.ascendingValue().isPresent() || sortField.descendingValue().isPresent(),
                        "Invalid value of sortValues for %s: ascendingValue or descendingValue is required",
                        field);
            });
        }
        sortValues = ImmutableMap.copyOf(sortValues);
    }

    public String directionValue(boolean ascending)
    {
        return ascending ? ascendingValue.orElseThrow() : descendingValue.orElseThrow();
    }

    public Optional<String> sortValue(String field, boolean ascending)
    {
        SortField sortField = sortValues.get(field);
        if (sortField == null) {
            return Optional.empty();
        }
        return sortField.valueForDirection(ascending);
    }

    public boolean isBinaryOrdered(String field)
    {
        SortField sortField = sortValues.get(field);
        return sortField != null && sortField.binaryOrder();
    }

    public boolean supportsNullsOrder(String field, boolean ascending, boolean nullsFirst)
    {
        SortField sortField = sortValues.get(field);
        if (sortField == null) {
            return false;
        }
        return sortField.nullsOrder()
                .or(() -> nullsOrder)
                .map(order -> order.isNullsFirst(ascending) == nullsFirst)
                .orElse(false);
    }

    public boolean supportsMultipleColumns(boolean isArraySortParam)
    {
        return directionParam.isEmpty() && (sortSeparator.isPresent() || isArraySortParam);
    }

    public Stream<String> parameterNames()
    {
        return Stream.concat(Stream.of(sortParam), directionParam.stream());
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static final class SortField
    {
        private final Optional<String> value;
        private final Optional<String> ascendingValue;
        private final Optional<String> descendingValue;
        private final boolean binaryOrder;
        private final Optional<NullsOrder> nullsOrder;

        private SortField(
                Optional<String> value,
                Optional<String> ascendingValue,
                Optional<String> descendingValue,
                boolean binaryOrder,
                Optional<NullsOrder> nullsOrder)
        {
            this.value = requireNonNull(value, "value is null");
            this.ascendingValue = requireNonNull(ascendingValue, "ascendingValue is null");
            this.descendingValue = requireNonNull(descendingValue, "descendingValue is null");
            this.binaryOrder = binaryOrder;
            this.nullsOrder = requireNonNull(nullsOrder, "nullsOrder is null");
            checkArgument(
                    !(value.isPresent() && (ascendingValue.isPresent() || descendingValue.isPresent())),
                    "value can't be used with ascendingValue or descendingValue");
            checkArgument(
                    value.isPresent() || ascendingValue.isPresent() || descendingValue.isPresent(),
                    "value, ascendingValue, or descendingValue is required");
        }

        public static SortField ofValue(String value)
        {
            return builder().setValue(value).build();
        }

        public static Builder builder()
        {
            return new Builder();
        }

        public Optional<String> value()
        {
            return value;
        }

        public Optional<String> ascendingValue()
        {
            return ascendingValue;
        }

        public Optional<String> descendingValue()
        {
            return descendingValue;
        }

        public boolean binaryOrder()
        {
            return binaryOrder;
        }

        public Optional<NullsOrder> nullsOrder()
        {
            return nullsOrder;
        }

        public Optional<String> valueForDirection(boolean ascending)
        {
            if (value.isPresent()) {
                return value;
            }
            return ascending ? ascendingValue : descendingValue;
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
            SortField that = (SortField) o;
            return binaryOrder == that.binaryOrder
                    && value.equals(that.value)
                    && ascendingValue.equals(that.ascendingValue)
                    && descendingValue.equals(that.descendingValue)
                    && nullsOrder.equals(that.nullsOrder);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(value, ascendingValue, descendingValue, binaryOrder, nullsOrder);
        }

        @Override
        public String toString()
        {
            return "SortField{" +
                    "value=" + value +
                    ", ascendingValue=" + ascendingValue +
                    ", descendingValue=" + descendingValue +
                    ", binaryOrder=" + binaryOrder +
                    ", nullsOrder=" + nullsOrder +
                    '}';
        }

        public static class Builder
        {
            private Optional<String> value = Optional.empty();
            private Optional<String> ascendingValue = Optional.empty();
            private Optional<String> descendingValue = Optional.empty();
            private boolean binaryOrder;
            private Optional<NullsOrder> nullsOrder = Optional.empty();

            private Builder() {}

            public Builder setValue(String value)
            {
                this.value = Optional.of(requireNonNull(value, "value is null"));
                return this;
            }

            public Builder setValue(Optional<String> value)
            {
                this.value = requireNonNull(value, "value is null");
                return this;
            }

            public Builder setAscendingValue(String ascendingValue)
            {
                this.ascendingValue = Optional.of(requireNonNull(ascendingValue, "ascendingValue is null"));
                return this;
            }

            public Builder setAscendingValue(Optional<String> ascendingValue)
            {
                this.ascendingValue = requireNonNull(ascendingValue, "ascendingValue is null");
                return this;
            }

            public Builder setDescendingValue(String descendingValue)
            {
                this.descendingValue = Optional.of(requireNonNull(descendingValue, "descendingValue is null"));
                return this;
            }

            public Builder setDescendingValue(Optional<String> descendingValue)
            {
                this.descendingValue = requireNonNull(descendingValue, "descendingValue is null");
                return this;
            }

            public Builder setBinaryOrder(boolean binaryOrder)
            {
                this.binaryOrder = binaryOrder;
                return this;
            }

            public Builder setNullsOrder(NullsOrder nullsOrder)
            {
                this.nullsOrder = Optional.of(requireNonNull(nullsOrder, "nullsOrder is null"));
                return this;
            }

            public Builder setNullsOrder(Optional<NullsOrder> nullsOrder)
            {
                this.nullsOrder = requireNonNull(nullsOrder, "nullsOrder is null");
                return this;
            }

            public SortField build()
            {
                return new SortField(value, ascendingValue, descendingValue, binaryOrder, nullsOrder);
            }
        }
    }

    public static class Builder
    {
        private String sortParam;
        private Map<String, SortField> sortValues = ImmutableMap.of();
        private Optional<String> directionParam = Optional.empty();
        private Optional<String> ascendingValue = Optional.empty();
        private Optional<String> descendingValue = Optional.empty();
        private Optional<String> sortSeparator = Optional.empty();
        private Optional<NullsOrder> nullsOrder = Optional.empty();

        private Builder() {}

        public Builder setSortParam(String sortParam)
        {
            this.sortParam = sortParam;
            return this;
        }

        public Builder setSortValues(Map<String, SortField> sortValues)
        {
            this.sortValues = sortValues;
            return this;
        }

        public Builder setDirectionParam(String directionParam)
        {
            this.directionParam = Optional.ofNullable(directionParam);
            return this;
        }

        public Builder setDirectionParam(Optional<String> directionParam)
        {
            this.directionParam = requireNonNull(directionParam, "directionParam is null");
            return this;
        }

        public Builder setAscendingValue(String ascendingValue)
        {
            this.ascendingValue = Optional.ofNullable(ascendingValue);
            return this;
        }

        public Builder setAscendingValue(Optional<String> ascendingValue)
        {
            this.ascendingValue = requireNonNull(ascendingValue, "ascendingValue is null");
            return this;
        }

        public Builder setDescendingValue(String descendingValue)
        {
            this.descendingValue = Optional.ofNullable(descendingValue);
            return this;
        }

        public Builder setDescendingValue(Optional<String> descendingValue)
        {
            this.descendingValue = requireNonNull(descendingValue, "descendingValue is null");
            return this;
        }

        public Builder setSortSeparator(String sortSeparator)
        {
            this.sortSeparator = Optional.ofNullable(sortSeparator);
            return this;
        }

        public Builder setSortSeparator(Optional<String> sortSeparator)
        {
            this.sortSeparator = requireNonNull(sortSeparator, "sortSeparator is null");
            return this;
        }

        public Builder setNullsOrder(NullsOrder nullsOrder)
        {
            this.nullsOrder = Optional.ofNullable(nullsOrder);
            return this;
        }

        public Builder setNullsOrder(Optional<NullsOrder> nullsOrder)
        {
            this.nullsOrder = requireNonNull(nullsOrder, "nullsOrder is null");
            return this;
        }

        public Sorting build()
        {
            return new Sorting(sortParam, sortValues, directionParam, ascendingValue, descendingValue, sortSeparator, nullsOrder);
        }
    }
}
