"""Copie les données Parquet Gold vers la zone processed, par lots."""
import argparse
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pyarrow as pa
from common import RAW_PARQUET, PROCESSED, ensure_dirs

def main():
    parser = argparse.ArgumentParser(description="Ingestion des mesures industrielles")
    parser.add_argument("--batch-size", type=int, default=100_000)
    args = parser.parse_args()
    ensure_dirs()
    if not RAW_PARQUET.exists():
        raise FileNotFoundError(f"Source absente : {RAW_PARQUET}")

    # La lecture par lots évite de charger les 4,1 millions de lignes en mémoire.
    dataset = ds.dataset(str(RAW_PARQUET), format="parquet", partitioning="hive")
    output = PROCESSED / "measurements.parquet"
    writer, total = None, 0
    try:
        for batch in dataset.to_batches(batch_size=args.batch_size):
            if writer is None:
                writer = pq.ParquetWriter(output, batch.schema, compression="zstd")
            writer.write_table(pa.Table.from_batches([batch]))
            total += batch.num_rows
            print(f"{total:,} lignes lues")
    finally:
        if writer:
            writer.close()
    print(f"Fichier créé : {output} ({total:,} lignes)")

if __name__ == "__main__":
    main()
