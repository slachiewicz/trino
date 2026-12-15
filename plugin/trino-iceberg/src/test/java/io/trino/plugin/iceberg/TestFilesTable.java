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
package io.trino.plugin.iceberg;

import io.trino.plugin.iceberg.system.FilesTable;
import io.trino.spi.classloader.ThreadContextClassLoader;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static io.trino.spi.connector.DynamicFilterSnapshot.EMPTY;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TestFilesTable
{
    @Test
    void testManifestEnumerationUsesPluginClassLoader()
    {
        Table table = mock(Table.class);
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        when(table.schema()).thenReturn(schema);
        when(table.specs()).thenReturn(Map.of(0, PartitionSpec.unpartitioned()));

        TableScan scan = mock(TableScan.class);
        Snapshot snapshot = mock(Snapshot.class);
        FileIO fileIO = mock(FileIO.class);
        when(table.newScan()).thenReturn(scan);
        when(scan.snapshot()).thenReturn(snapshot);
        when(table.io()).thenReturn(fileIO);
        when(snapshot.allManifests(fileIO)).thenAnswer(invocation -> {
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(FilesTable.class.getClassLoader());
            return List.of();
        });

        FilesTable filesTable = new FilesTable(new SchemaTableName("test", "table$files"), TESTING_TYPE_MANAGER, table, OptionalLong.empty());
        ClassLoader callerClassLoader = new ClassLoader(null) {};
        try (ConnectorSplitSource splitSource = filesTable.splitSource(SESSION, TupleDomain.all()).orElseThrow();
                ThreadContextClassLoader _ = new ThreadContextClassLoader(callerClassLoader)) {
            assertThat(splitSource.getNextBatch(1, EMPTY).join()).isEmpty();
            assertThat(splitSource.isFinished()).isTrue();
            assertThat(Thread.currentThread().getContextClassLoader()).isSameAs(callerClassLoader);
        }
    }
}
