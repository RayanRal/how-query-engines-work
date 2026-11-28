// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.andygrove.kquery.datasource

import io.andygrove.kquery.datatypes.ArrowAllocator
import io.andygrove.kquery.datatypes.ArrowFieldVector
import io.andygrove.kquery.datatypes.RecordBatch
import io.andygrove.kquery.datatypes.Schema
import java.math.BigDecimal
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DecimalVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VarBinaryVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.arrow.schema.SchemaConverter
import org.apache.parquet.column.ColumnReader
import org.apache.parquet.column.impl.ColumnReadStoreImpl
import org.apache.parquet.column.page.PageReadStore
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType

class ParquetDataSource(val filename: String) : DataSource {

  override fun schema(): Schema {
    return ParquetScan(filename, listOf()).use {
      val arrowSchema = SchemaConverter().fromParquet(it.schema).arrowSchema
      io.andygrove.kquery.datatypes.SchemaConverter.fromArrow(arrowSchema)
    }
  }

  override fun scan(projection: List<String>): Sequence<RecordBatch> {
    return ParquetScan(filename, projection)
  }
}
/**
 * Based on blog post at https://www.arm64.ca/post/reading-parquet-files-java/
 */
class ParquetScan(filename: String, private val columns: List<String>) :
    AutoCloseable, Sequence<RecordBatch> {

  private val reader =
      ParquetFileReader.open(
          HadoopInputFile.fromPath(Path(filename), Configuration()))
  val schema = reader.footer.fileMetaData.schema

  override fun iterator(): Iterator<RecordBatch> {
    return ParquetIterator(reader, columns)
  }

  override fun close() {
    reader.close()
  }
}

class ParquetIterator(
    private val reader: ParquetFileReader,
    private val projectedColumns: List<String>
) : Iterator<RecordBatch> {

  val parquetSchema = reader.footer.fileMetaData.schema

  val arrowSchema = SchemaConverter().fromParquet(parquetSchema).arrowSchema

  /** Output columns in order. Empty projection means all columns, as in CSV. */
  private val outputColumns =
      projectedColumns.ifEmpty { arrowSchema.fields.map { it.name } }

  /** Each column is read once, even if the projection names it twice. */
  private val readColumns = outputColumns.distinct()

  private val readArrowSchema =
      org.apache.arrow.vector.types.pojo.Schema(
          readColumns.map { name ->
            arrowSchema.fields.find { it.name == name }
          })

  private val outputSchema =
      io.andygrove.kquery.datatypes.SchemaConverter.fromArrow(
          org.apache.arrow.vector.types.pojo.Schema(
              outputColumns.map { readArrowSchema.findField(it) }))

  /**
   * Only the projected columns are requested from the reader, so column chunks
   * for other columns are never read from disk.
   */
  val requestedParquetSchema =
      MessageType(
              parquetSchema.name, readColumns.map { parquetSchema.getType(it) })
          .also { reader.setRequestedSchema(it) }

  var batch: RecordBatch? = null

  override fun hasNext(): Boolean {
    batch = nextBatch()
    return batch != null
  }

  override fun next(): RecordBatch {
    val next = batch
    batch = null
    return next!!
  }

  private fun nextBatch(): RecordBatch? {
    val pages: PageReadStore? = reader.readNextRowGroup()
    if (pages == null) {
      return null
    }

    if (pages.rowCount > Integer.MAX_VALUE) {
      throw IllegalStateException()
    }

    val rows = pages.rowCount.toInt()
    println("Reading $rows rows")

    val root =
        VectorSchemaRoot.create(readArrowSchema, ArrowAllocator.rootAllocator)
    try {
      root.fieldVectors.forEach { it.setInitialCapacity(rows) }
      root.allocateNew()

      // Read each projected column straight from its column chunk into the
      // matching Arrow vector, without assembling rows in between.
      val columnStore =
          ColumnReadStoreImpl(
              pages,
              GroupRecordConverter(requestedParquetSchema).rootConverter,
              requestedParquetSchema,
              reader.footer.fileMetaData.createdBy)

      for ((name, vector) in readColumns.zip(root.fieldVectors)) {
        columnStore.readerFor(name).readInto(vector, rows)
      }

      root.rowCount = rows
    } catch (e: Throwable) {
      // the batch never reaches a consumer, so release its buffers here
      root.close()
      throw e
    }

    // A column named twice in the projection shares one vector; closing it
    // twice is safe in Arrow.
    return RecordBatch(
        outputSchema,
        outputColumns.map { ArrowFieldVector(root.getVector(it)) })
  }

  private fun ColumnReadStoreImpl.readerFor(name: String): ColumnReader =
      getColumnReader(
          requestedParquetSchema.getColumnDescription(arrayOf(name)))
}

/**
 * Copy [rows] values into [vector]. Lambdas: setters on vector, getters on
 * reader.
 */
private fun ColumnReader.readInto(vector: FieldVector, rows: Int) {
  when (vector) {
    is BitVector ->
        readValues(vector, rows) { i -> set(i, if (boolean) 1 else 0) }
    is IntVector -> readValues(vector, rows) { i -> set(i, integer) }
    is BigIntVector -> readValues(vector, rows) { i -> set(i, long) }
    is Float4Vector -> readValues(vector, rows) { i -> set(i, float) }
    is Float8Vector -> readValues(vector, rows) { i -> set(i, double) }
    is DecimalVector -> {
      // Parquet stores decimals as unscaled integers; the scale comes from the
      // Arrow vector
      when (descriptor.primitiveType.primitiveTypeName) {
        PrimitiveType.PrimitiveTypeName.INT32 ->
            readValues(vector, rows) { i ->
              set(i, BigDecimal.valueOf(integer.toLong(), scale))
            }
        PrimitiveType.PrimitiveTypeName.INT64 ->
            readValues(vector, rows) { i ->
              set(i, BigDecimal.valueOf(long, scale))
            }
        else ->
            throw IllegalStateException(
                "Unsupported Parquet type for decimal: ${descriptor.primitiveType}")
      }
    }
    // INT96 (legacy timestamps) is also read as binary
    is VarCharVector ->
        readValues(vector, rows) { i -> setSafe(i, binary.bytes) }
    is VarBinaryVector ->
        readValues(vector, rows) { i -> setSafe(i, binary.bytes) }
    else ->
        throw IllegalStateException(
            "Unsupported vector type: ${vector.javaClass}")
  }
}

/**
 * Loop over [rows] values of this column. A value is null when its definition
 * level is below the column's maximum; otherwise [set] writes it
 */
private inline fun <V : FieldVector> ColumnReader.readValues(
    vector: V,
    rows: Int,
    crossinline set: V.(Int) -> Unit
) {
  val maxDef = descriptor.maxDefinitionLevel
  for (i in 0 until rows) {
    if (currentDefinitionLevel < maxDef) {
      vector.setNull(i)
    } else {
      vector.set(i)
    }
    consume()
  }
}
