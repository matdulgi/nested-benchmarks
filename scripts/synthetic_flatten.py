import os
import glob
import uuid
import shutil
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import numpy as np

INPUT_ROOT = "data/nested"

def generate_ids(n):
    return [str(uuid.uuid4()) for _ in range(n)]

def get_primary_key(df, table_name):
    if "e_id" in df.columns and table_name == "employee":
        return df["e_id"], "e_id"
    elif "r_id" in df.columns and table_name == "referer":
        return df["r_id"], "r_id"
    else:
        pk_col_name = f"{table_name}_id"
        if pk_col_name in df.columns:
            return df[pk_col_name], pk_col_name
        else:
            return generate_ids(len(df)), pk_col_name

def save_table(df, output_dir, table_name):
    if df.empty:
        return

    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, f"{table_name}.parquet")

    try:
        table = pa.Table.from_pandas(df)
        pq.write_table(table, output_path, compression='snappy')
        # [DEBUG] print on save success
        print(f"   [Saved] {table_name}.parquet ({len(df)} rows)")
    except Exception as e:
        print(f"   [ERROR] Failed to save {table_name}: {e}")

def flatten_recursive(df, output_dir, table_name, parent_pk_col=None, parent_pk_vals=None):
    current_df = df.copy()

    # 1. Link parent key
    if parent_pk_col and parent_pk_vals is not None:
        current_df[parent_pk_col] = parent_pk_vals.values

    # 2. Set primary key
    pk_vals, pk_col_name = get_primary_key(current_df, table_name)
    current_df[pk_col_name] = pk_vals

    scalar_cols = []
    list_cols = []

    # 3. Classify columns
    for col in current_df.columns:
        if col == pk_col_name or col == parent_pk_col:
            scalar_cols.append(col)
            continue

        first_valid_idx = current_df[col].first_valid_index()
        if first_valid_idx is None:
            scalar_cols.append(col)
            continue

        sample_val = current_df[col].loc[first_valid_idx]

        # [IMPORTANT] List type detection logic
        if isinstance(sample_val, (list, np.ndarray)):
            list_cols.append(col)
        else:
            scalar_cols.append(col)

    # 4. Save current table
    save_df = current_df[scalar_cols].copy()
    save_df = save_df.drop_duplicates(subset=[pk_col_name])
    save_table(save_df, output_dir, table_name)

    # 5. Recursively process child tables
    for list_col in list_cols:
        exploded_df = current_df[[pk_col_name, list_col]].explode(list_col)
        exploded_df = exploded_df.dropna(subset=[list_col])

        if exploded_df.empty:
            continue

        # Only normalize when list items are dictionaries
        sample_child = exploded_df[list_col].iloc[0]
        if isinstance(sample_child, dict):
            normalized_data = pd.json_normalize(exploded_df[list_col].tolist())
            normalized_data.index = exploded_df.index

            flatten_recursive(
                df=normalized_data,
                output_dir=output_dir,
                table_name=list_col,
                parent_pk_col=pk_col_name,
                parent_pk_vals=exploded_df[pk_col_name]
            )
        else:
            # For simple lists (e.g., [1, 2, 3]), add direct save logic if needed
            pass

def process_directory(full_dir_path):
    rel_path = os.path.relpath(full_dir_path, INPUT_ROOT)

    # Skip 100k-row datasets
    if "100000" in rel_path:
        # print(f"Skipping (100k): {rel_path}")
        return

    parts = rel_path.split(os.sep)
    if parts:
        parts[0] = f"{parts[0]}_flat"

    target_dir = os.path.join(INPUT_ROOT, *parts)

    print(f"Processing: {rel_path} -> {target_dir}")

    try:
        df = pd.read_parquet(full_dir_path)
        if df.empty:
            print(f"   [WARNING] Dataframe is empty: {full_dir_path}")
            return

        if os.path.exists(target_dir):
            shutil.rmtree(target_dir)

        flatten_recursive(df, target_dir, "employee")

    except Exception as e:
        print(f"   [FATAL ERROR] Could not process {full_dir_path}: {e}")

def main():
    if not os.path.exists(INPUT_ROOT):
        print(f"Error: Directory '{INPUT_ROOT}' does not exist.")
        return

    target_dirs = []
    for root, dirs, files in os.walk(INPUT_ROOT):
        if "_flat" in root: continue

        has_parquet = any(f.endswith(".parquet") for f in files)
        if has_parquet:
            target_dirs.append(root)

    print(f"Found {len(target_dirs)} directories. Starting process...")

    for dir_path in target_dirs:
        process_directory(dir_path)

if __name__ == "__main__":
    main()
    print("\nAll tasks completed.")