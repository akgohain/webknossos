#!/usr/bin/env python3

import argparse
import json
from pathlib import Path

import numpy as np
import zarr


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-path", required=True)
    parser.add_argument("--layer-name", required=True)
    parser.add_argument("--segment-id", required=True, type=np.uint64)
    return parser.parse_args()


def iter_block_coords(shape, chunks):
    grid_shape = [int((s + c - 1) // c) for s, c in zip(shape, chunks)]
    for index in np.ndindex(*grid_shape):
        yield tuple(slice(i * c, min((i + 1) * c, s)) for i, c, s in zip(index, chunks, shape))


def sanitize_zarr_v3_metadata(array_path: Path) -> None:
    zarr_json_path = array_path / "zarr.json"
    if not zarr_json_path.exists():
        return

    metadata = json.loads(zarr_json_path.read_text())
    # The container's bundled zarr-python cannot parse the optional v3
    # storage_transformers field, even when it is an empty list.
    if "storage_transformers" in metadata:
        metadata.pop("storage_transformers", None)
        zarr_json_path.write_text(json.dumps(metadata, indent=2) + "\n")


def main():
    args = parse_args()
    dataset_path = Path(args.dataset_path)
    properties_path = dataset_path / "datasource-properties.json"
    properties = json.loads(properties_path.read_text())

    layer = next((layer for layer in properties["dataLayers"] if layer["name"] == args.layer_name), None)
    if layer is None:
        raise SystemExit(f"Layer {args.layer_name!r} not found in {properties_path}")
    if layer.get("category") != "segmentation":
        raise SystemExit(f"Layer {args.layer_name!r} is not a segmentation layer")

    largest_segment_id = 0
    for mag in layer["mags"]:
        relative_path = mag.get("path") or f"{args.layer_name}/{mag['mag']}"
        sanitize_zarr_v3_metadata(dataset_path / relative_path)
        array = zarr.open(dataset_path / relative_path, mode="r+")
        chunks = array.chunks or array.shape
        for block_slices in iter_block_coords(array.shape, chunks):
            block = np.asarray(array[block_slices])
            mask = block == args.segment_id
            if mask.any():
                block = block.copy()
                block[mask] = 0
                array[block_slices] = block
            if block.size > 0:
                block_max = int(block.max())
                if block_max > largest_segment_id:
                    largest_segment_id = block_max

    if "largestSegmentId" in layer:
        layer["largestSegmentId"] = largest_segment_id
    properties_path.write_text(json.dumps(properties, indent=2) + "\n")


if __name__ == "__main__":
    main()
