import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

public final class Seed {
  private static final TableIdentifier EVENTS = TableIdentifier.of("smoke", "events");

  public static void main(String[] args) throws Exception {
    try (var catalog = new RESTCatalog()) {
      catalog.initialize("polaris", Map.of(
          "uri", "http://polaris:8181/api/catalog",
          "warehouse", "probe_smoke",
          "credential", "root:probe-smoke-catalog-secret",
          "scope", "PRINCIPAL_ROLE:ALL",
          "header.Polaris-Realm", "POLARIS",
          "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
          "s3.endpoint", "http://rustfs:9000",
          "s3.path-style-access", "true"));
      var namespace = Namespace.of("smoke");
      if (!catalog.namespaceExists(namespace)) {
        catalog.createNamespace(namespace);
      }
      var schema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "region", Types.StringType.get()));
      var spec = PartitionSpec.builderFor(schema).identity("region").build();
      var table = catalog.tableExists(EVENTS)
          ? catalog.loadTable(EVENTS)
          : catalog.createTable(EVENTS, schema, spec,
              "s3://probe-iceberg-smoke/smoke/events", Map.of("format-version", "2"));
      if (table.currentSnapshot() != null) {
        if ("1".equals(table.currentSnapshot().summary().get(SnapshotSummary.TOTAL_POS_DELETES_PROP))) {
          System.out.println("Iceberg fixture already exists");
          return;
        }
        throw new IllegalStateException("Incomplete smoke fixture. Reset the smoke stack and seed again.");
      }
      var factory = new GenericFileWriterFactory.Builder(table)
          .dataFileFormat(FileFormat.PARQUET)
          .deleteFileFormat(FileFormat.PARQUET)
          .build();
      var hot = writeData(table, factory, "hot", 0, 20_000);
      var cold = writeData(table, factory, "cold", 20_000, 32);
      table.newAppend().appendFile(hot).appendFile(cold).commit();

      var deletePath = table.location() + "/data/region=hot/delete.parquet";
      var delete = factory.newPositionDeleteWriter(
          EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(deletePath)),
          table.spec(), partition(table, "hot"));
      try (delete) {
        delete.write(PositionDelete.<Record>create().set(hot.location(), 7));
      }
      table.newRowDelta().addDeletes(delete.toDeleteFile()).commit();
      System.out.println("Seeded 20,032 rows in two partitions with a V2 position delete");
    }
  }

  private static DataFile writeData(
      Table table, GenericFileWriterFactory factory, String region, long first, int count)
      throws Exception {
    var path = table.location() + "/data/region=" + region + "/rows.parquet";
    var writer = factory.newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(path)),
        table.spec(), partition(table, region));
    try (writer) {
      var record = GenericRecord.create(table.schema());
      record.setField("region", region);
      for (long id = first; id < first + count; id++) {
        record.setField("id", id);
        writer.write(record);
      }
    }
    return writer.toDataFile();
  }

  private static PartitionData partition(Table table, String region) {
    var partition = new PartitionData(table.spec().partitionType());
    partition.set(0, region);
    return partition;
  }
}
