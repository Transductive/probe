import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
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
      seedMetadataFixtures(catalog, schema, spec);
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
      long baseline = table.currentSnapshot().snapshotId();

      var deletePath = table.location() + "/data/region=hot/delete.parquet";
      var delete = factory.newPositionDeleteWriter(
          EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(deletePath)),
          table.spec(), partition(table, "hot"));
      try (delete) {
        delete.write(PositionDelete.<Record>create().set(hot.location(), 7));
      }
      table.newRowDelta().addDeletes(delete.toDeleteFile()).commit();
      table.manageSnapshots().createTag("baseline", baseline)
          .createBranch("inspection", baseline).setMinSnapshotsToKeep("inspection", 2)
          .setMaxRefAgeMs("baseline", 86_400_000L).commit();
      System.out.println("Seeded 20,032 rows in two partitions with a V2 position delete");
    }
  }

  // Deliberately reference nonexistent Parquet objects. Both Spark and Probe must
  // be able to inspect these metadata-only tables without opening the data files.
  private static void seedMetadataFixtures(RESTCatalog catalog, Schema schema, PartitionSpec spec) {
    var evolved = TableIdentifier.of("smoke", "metadata_evolved");
    if (!catalog.tableExists(evolved)) {
      var table = catalog.createTable(evolved, schema, spec,
          "s3://probe-iceberg-smoke/smoke/metadata_evolved", Map.of("format-version", "2"));
      table.newAppend().appendFile(DataFiles.builder(table.spec())
          .withPath(table.location() + "/old.parquet").withFormat(FileFormat.PARQUET)
          .withPartitionPath("region=hot").withRecordCount(10).withFileSizeInBytes(1200).build()).commit();
      table.updateSpec().addField("id").commit();
      table.newAppend().appendFile(DataFiles.builder(table.spec())
          .withPath(table.location() + "/new.parquet").withFormat(FileFormat.PARQUET)
          .withPartitionPath("region=hot/id=42").withRecordCount(4).withFileSizeInBytes(400).build()).commit();
      table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
          .withPath(table.location() + "/equality-delete.parquet").withFormat(FileFormat.PARQUET)
          .withPartitionPath("region=hot/id=42").withRecordCount(1).withFileSizeInBytes(80).build()).commit();
    }
    var unpartitioned = TableIdentifier.of("smoke", "metadata_unpartitioned");
    if (!catalog.tableExists(unpartitioned)) {
      var table = catalog.createTable(unpartitioned, schema, PartitionSpec.unpartitioned(),
          "s3://probe-iceberg-smoke/smoke/metadata_unpartitioned", Map.of("format-version", "2"));
      table.newAppend().appendFile(DataFiles.builder(table.spec())
          .withPath(table.location() + "/metadata-only.parquet").withFormat(FileFormat.PARQUET)
          .withRecordCount(7).withFileSizeInBytes(700).build()).commit();
    }
    var empty = TableIdentifier.of("smoke", "metadata_empty");
    if (!catalog.tableExists(empty)) {
      catalog.createTable(empty, schema, spec,
          "s3://probe-iceberg-smoke/smoke/metadata_empty", Map.of("format-version", "2"));
    }
    var many = TableIdentifier.of("smoke", "metadata_many");
    if (!catalog.tableExists(many)) {
      var table = catalog.createTable(many, schema, PartitionSpec.unpartitioned(),
          "s3://probe-iceberg-smoke/smoke/metadata_many", Map.of("format-version", "2"));
      for (int manifest = 0; manifest < 2; manifest++) {
        var append = table.newFastAppend();
        for (int file = 0; file < 150; file++) {
          append.appendFile(DataFiles.builder(table.spec())
              .withPath(table.location() + "/" + manifest + "-" + file + ".parquet")
              .withFormat(FileFormat.PARQUET).withRecordCount(1).withFileSizeInBytes(100).build());
        }
        append.commit();
      }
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
