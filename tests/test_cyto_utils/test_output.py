import io
import pathlib
import random
import tempfile
import time

import pandas as pd
import pytest

from pycytominer import aggregate, annotate, consensus, feature_select, normalize
from pycytominer.cyto_utils.anndata_utils import is_anndata
from pycytominer.cyto_utils.load import load_profiles
from pycytominer.cyto_utils.output import (
    check_compression_method,
    output,
    set_compression_method,
)

random.seed(123)

# Get temporary directory
TMPDIR = tempfile.gettempdir()

# Build data to use in tests
DATA_DF = pd.DataFrame({
    "Metadata_plate": ["a", "a", "a", "a", "b", "b", "b", "b"],
    "Metadata_treatment": [
        "drug",
        "drug",
        "control",
        "control",
        "drug",
        "drug",
        "control",
        "control",
    ],
    "x": [1, 2, 8, 2, 5, 5, 5, 1],
    "y": [3, 1, 7, 4, 5, 9, 6, 1],
    "z": [1, 8, 2, 5, 6, 22, 2, 2],
    "zz": [14, 46, 1, 6, 30, 100, 2, 2],
}).reset_index(drop=True)

# Set default compression options
TEST_COMPRESSION_OPTIONS = {"method": "gzip"}


def test_output_default():
    output_filename = pathlib.Path(f"{TMPDIR}/test_compress.csv.gz")

    output_result = output(
        df=DATA_DF,
        output_filename=output_filename,
        compression_options=TEST_COMPRESSION_OPTIONS,
        float_format=None,
    )
    result = pd.read_csv(output_result)

    pd.testing.assert_frame_equal(
        result, DATA_DF, check_names=False, check_exact=False, atol=1e-3
    )

    # test with an output_type of None
    output_result = output(
        df=DATA_DF,
        output_filename=output_filename,
        compression_options=TEST_COMPRESSION_OPTIONS,
        float_format=None,
        output_type=None,
    )
    result = pd.read_csv(output_result)

    pd.testing.assert_frame_equal(
        result, DATA_DF, check_names=False, check_exact=False, atol=1e-3
    )


def test_output_tsv():
    # Test input filename of writing a tab separated file
    output_filename = pathlib.Path(f"{TMPDIR}/test_compress.tsv.gz")
    output_result = output(
        df=DATA_DF,
        sep="\t",
        output_filename=output_filename,
        compression_options=TEST_COMPRESSION_OPTIONS,
        float_format=None,
    )

    result = pd.read_csv(output_result, sep="\t")
    pd.testing.assert_frame_equal(
        result, DATA_DF, check_names=False, check_exact=False, atol=1e-3
    )


def test_output_parquet():
    """
    Tests using output function with parquet type
    """

    output_filename = pathlib.Path(f"{TMPDIR}/test_output.parquet")

    # test with base output arguments and
    # kwargs output arguments for pd.DataFrame.to_parquet
    output_result = output(
        df=DATA_DF,
        output_filename=output_filename,
        output_type="parquet",
    )
    result = pd.read_parquet(output_result)

    pd.testing.assert_frame_equal(
        result, DATA_DF, check_names=False, check_exact=False, atol=1e-3
    )


@pytest.mark.parametrize(
    "output_type,output_filename,expected_result",
    [
        # anndata h5ad
        ("anndata_h5ad", "example.h5ad", "h5ad"),
        # anndata zarr
        ("anndata_zarr", "example.zarr", "zarr"),
        # parquet
        ("parquet", "example.parquet", None),
    ],
)
def test_output_anndata(
    tmp_path: pathlib.Path, output_type: str, output_filename: str, expected_result: str
):
    """
    Tests using output function with anndata type
    """

    output_path = tmp_path / "test_output_anndata"

    # test with base output arguments and
    # kwargs output arguments for pd.DataFrame.to_parquet
    output_result = output(
        df=DATA_DF,
        output_filename=output_path,
        output_type=output_type,
    )

    assert pathlib.Path(output_result).exists()
    assert is_anndata(output_result) == expected_result


def test_output_none():
    output_filename = pathlib.Path(f"{TMPDIR}/test_output_none.csv")
    compression = None
    output(
        df=DATA_DF,
        output_filename=output_filename,
        compression_options=compression,
        float_format=None,
    )

    result = pd.read_csv(output_filename)
    pd.testing.assert_frame_equal(
        result, DATA_DF, check_names=False, check_exact=False, atol=1e-3
    )


def test_output_exception():
    output_filename = pathlib.Path(f"{TMPDIR}/test_compress_warning.csv.zip")
    with pytest.raises(Exception) as e:
        output(
            df=DATA_DF,
            output_filename=output_filename,
            output_type="csv",
            compression_options="not an option",
        )

    assert "not supported" in str(e.value)


def test_check_set_compression():
    check_compression_method(compression="gzip")

    with pytest.raises(ValueError) as e:
        check_compression_method(compression="THIS WILL NOT WORK")

    assert "not supported" in str(e.value)

    compression = set_compression_method(compression="gzip")
    assert compression == {"method": "gzip"}

    compression = set_compression_method(compression=None)
    assert compression == {"method": None}

    compression = set_compression_method(compression={"method": "gzip", "mtime": 1})
    assert compression == {"method": "gzip", "mtime": 1}

    compression = set_compression_method(compression={"method": None, "mtime": 1})
    assert compression == {"method": None, "mtime": 1}

    with pytest.raises(ValueError) as e:
        compression = set_compression_method(compression="THIS WILL NOT WORK")

    assert "not supported" in str(e.value)

    with pytest.raises(ValueError) as e:
        compression = set_compression_method(
            compression={"method": "THIS WILL NOT WORK"}
        )

    assert "not supported" in str(e.value)


def test_output_no_timestamp():
    # The default behavior is to ignore timestamps
    buffer = io.BytesIO()

    output(
        df=DATA_DF,
        output_filename=buffer,
        float_format=None,
    )

    buffer_output = buffer.getvalue()

    # Simulate different timestamp
    time.sleep(2)

    buffer = io.BytesIO()
    output(
        df=DATA_DF,
        output_filename=buffer,
        float_format=None,
    )
    assert buffer_output == buffer.getvalue()

    # Simulate different time stamps
    buffer = io.BytesIO()
    output(
        df=DATA_DF,
        output_filename=buffer,
        float_format=None,
        compression_options=TEST_COMPRESSION_OPTIONS,
    )
    buffer_output = buffer.getvalue()

    time.sleep(2)
    buffer = io.BytesIO()
    output(
        df=DATA_DF,
        output_filename=buffer,
        float_format=None,
        compression_options=TEST_COMPRESSION_OPTIONS,
    )
    assert buffer_output != buffer.getvalue()


def _written_format(path: pathlib.Path) -> str:
    """Identify the on-disk format from the file contents, not the filename."""
    # checking for anndata format first, since anndata files can have a .parquet suffix
    if anndata_format := is_anndata(path):
        return f"anndata_{anndata_format}"

    # return if the file is parquet or csv based on the first 4 bytes of the file
    return "parquet" if path.read_bytes()[:4] == b"PAR1" else "csv"


@pytest.mark.parametrize(
    "filename,expected_format",
    [
        ("profiles.csv", "csv"),
        ("profiles.csv.gz", "csv"),
        ("profiles.tsv", "csv"),
        ("profiles.CSV.GZ", "csv"),
        ("profiles", "parquet"),
        ("profiles.txt", "parquet"),
        ("profiles.parquet", "parquet"),
        ("plate.1.PARQUET", "parquet"),
        ("profiles.h5ad", "anndata_h5ad"),
        ("profiles.zarr", "anndata_zarr"),
    ],
)
def test_output_infers_type_from_filename(
    tmp_path: pathlib.Path, filename: str, expected_format: str
):
    """Tests for the output function inferring the output type from the filename."""
    result = output(df=DATA_DF, output_filename=tmp_path / filename)

    assert _written_format(pathlib.Path(result)) == expected_format


def test_output_explicit_type_overrides_filename(tmp_path: pathlib.Path):
    result = output(
        df=DATA_DF,
        output_filename=tmp_path / "profiles.parquet",
        output_type="csv",
        compression_options=None,
    )

    pd.testing.assert_frame_equal(pd.read_csv(result), DATA_DF)


@pytest.mark.parametrize(
    "parameterized_pycytominer_function,kwargs",
    [
        (
            aggregate,
            {"strata": ["Metadata_Well"], "features": ["Cells_AreaShape_Area"]},
        ),
        (
            annotate,
            {
                "platemap": pd.DataFrame({"Metadata_well_position": ["A01", "A02"]}),
                "join_on": ["Metadata_well_position", "Metadata_Well"],
            },
        ),
        (normalize, {"features": ["Cells_AreaShape_Area"]}),
        (
            feature_select,
            {"operation": "variance_threshold", "features": ["Cells_AreaShape_Area"]},
        ),
        (
            consensus,
            {
                "replicate_columns": ["Metadata_Well"],
                "features": ["Cells_AreaShape_Area"],
            },
        ),
    ],
)
def test_core_functions_infer_type_from_filename(
    tmp_path: pathlib.Path, parameterized_pycytominer_function, kwargs: dict
):
    """The core functions must not override inference with a "csv" default."""
    profiles = pd.DataFrame({
        "Metadata_Plate": ["P1"] * 4,
        "Metadata_Well": ["A01", "A01", "A02", "A02"],
        "Cells_AreaShape_Area": [1.0, 2.0, 3.0, 5.0],
    })

    result = parameterized_pycytominer_function(
        profiles=profiles, output_file=tmp_path / "profiles.parquet", **kwargs
    )

    assert _written_format(pathlib.Path(result)) == "parquet"


@pytest.mark.parametrize("writer", ["output", "aggregate"])
@pytest.mark.parametrize(
    "filename,gzipped",
    [("profiles.csv", False), ("profiles.csv.gz", True), ("profiles.CSV.GZ", True)],
)
def test_csv_compression_follows_filename(
    tmp_path: pathlib.Path, writer: str, filename: str, gzipped: bool
):
    """Only a .gz filename is gzipped, and either file loads back."""
    path = tmp_path / filename
    if writer == "output":
        output(df=DATA_DF, output_filename=path)
    else:
        aggregate(
            profiles=DATA_DF,
            strata=["Metadata_plate"],
            features=["x"],
            output_file=path,
        )

    assert (path.read_bytes()[:2] == b"\x1f\x8b") == gzipped
    assert "Metadata_plate" in load_profiles(path).columns


@pytest.mark.parametrize("target", ["file", "buffer"])
def test_output_gzip_without_gz_filename(tmp_path: pathlib.Path, target: str):
    """An explicit request still compresses; a nameless buffer keeps gzip default."""
    if target == "file":
        path = tmp_path / "profiles.csv"
        output(df=DATA_DF, output_filename=path, compression_options="gzip")
        written = path.read_bytes()
    else:
        buffer = io.BytesIO()
        output(df=DATA_DF, output_filename=buffer)
        written = buffer.getvalue()

    assert written[:2] == b"\x1f\x8b"


@pytest.mark.parametrize("compression", [None, {"method": None}])
def test_output_gz_filename_without_compression_raises(
    tmp_path: pathlib.Path, compression
):
    """A ".gz" name with compression off could not be read back, so it raises."""

    # The error comes before any compute: a missing input file is never read
    path = tmp_path / "profiles.csv.gz"
    with pytest.raises(ValueError, match=r"ends in '\.gz'"):
        output(df=DATA_DF, output_filename=path, compression_options=compression)
    assert not path.exists()

    # the error comes before any compute: a missing input file is never read
    with pytest.raises(ValueError, match=r"ends in '\.gz'"):
        aggregate(
            profiles=str(tmp_path / "missing.csv"),
            strata=["Metadata_plate"],
            features=["x"],
            output_file=path,
            compression_options=compression,
        )


@pytest.mark.parametrize("filename", ["profiles", "profiles.txt"])
def test_inferred_parquet_output_round_trips(tmp_path: pathlib.Path, filename: str):
    """Parquet written to an unrecognized name can be read back by the next step."""

    # set aggregate to write parquet to a file with an unrecognized extension
    path = aggregate(
        profiles=DATA_DF,
        strata=["Metadata_plate"],
        features=["x"],
        output_file=tmp_path / filename,
    )

    # check that the file was written as parquet and can be read back
    assert pathlib.Path(path).exists()
    assert _written_format(pathlib.Path(path)) == "parquet"
    assert "Metadata_plate" in load_profiles(path).columns

    # check if normalize can read the generated parquet file
    normalize(profiles=path, features=["x"], meta_features=["Metadata_plate"])
