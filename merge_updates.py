# Copyright (C) 2026  Fabio Mazza
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
import pandas as pd
from pathlib import Path
import argparse

def merge_parquet_files(input_folder, pattern, output_folder):
    # Convertiamo le stringhe in oggetti Path
    input_path = Path(input_folder)
    output_path = Path(output_folder)

    # Trova tutti i file che corrispondono al pattern glob
    files = list(input_path.glob(pattern))
    
    if not files:
        print(f"No file found for pattern '{pattern}' in {input_path}")
        return

    print(f"Found {len(files)} files in {input_path}")

    # Legge i file e li unisce in un unico DataFrame
    # Usiamo una list comprehension per leggere ogni Path trovato
    parqs = []
    for f in files:
        try:
            parqs.append(pd.read_parquet(f))
        except Exception as e:
            print(f"Could not load file {f}, error: {e}")
    if len(parqs)< len(files):
        print(f"Only {len(parqs)}/ {len(files)} are valid")
    df = pd.concat(parqs, ignore_index=True)

    # Crea la cartella di output se non esiste (parents=True crea anche le cartelle intermedie)
    output_path.mkdir(parents=True, exist_ok=True)

    # Definisce il percorso del file finale
    final_file = output_path / "merged_files.parquet"

    # Salva il risultato
    df.to_parquet(final_file, index=False)
    print(f"Files merged, output saved at: {final_file}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Merge parquet files")
    
    parser.add_argument("input_folder", help="Folder containing the files")
    parser.add_argument("pattern", help="Pattern glob (es. '*.parquet')")
    parser.add_argument("output_folder", help="Output folder where to save the merged data")

    args = parser.parse_args()

    merge_parquet_files(args.input_folder, args.pattern, args.output_folder)