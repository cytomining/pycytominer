"""
Utility function to compress output data
"""

import os
import pathlib
from typing import Any, Literal, Optional, Union

import pandas as pd

COMPRESS_OPTIONS = ["gzip", None]
# mtime is fixed so that the same data always gives the same bytes
GZIP_OPTIONS = {"method": "gzip", "mtime": 1}

# keys are lowercase; any other suffix, or none, is written as parquet
SUFFIX_OUTPUT_TYPES: dict[
    str, Literal["csv", "parquet", "anndata_h5ad", "anndata_zarr"]
] = {
    ".csv": "csv",
    ".tsv": "csv",
    ".gz": "csv",  # e.g. "profiles.csv.gz"; only CSV output can be gzip-compressed
    ".parquet": "parquet",
    ".h5ad": "anndata_h5ad",
    ".zarr": "anndata_zarr",
}


def output(
    df: pd.DataFrame,
    output_filename: str,
    output_type: Literal["csv", "parquet", "anndata_h5ad", "anndata_zarr", None] = None,
    sep: str = ",",
    float_format: Optional[str] = None,
    compression_options: Optional[Union[str, dict[str, Any]]] = "infer",
    **kwargs,
) -> str:
    """Given an output file and compression options, write file to disk

    Parameters
    ----------
    df :  pandas.core.frame.DataFrame
        a pandas dataframe that will be written to file
    output_filename : str
        location of file to write
    output_type : str, optional
        type of output file to create: "csv", "parquet", "anndata_h5ad" or
        "anndata_zarr". If None, it is inferred from the output_filename suffix
        (case-insensitive): ".csv", ".tsv" or ".gz" give "csv", ".h5ad" and
        ".zarr" give AnnData, and any other suffix, or none, gives "parquet".
        File-like objects are written as "csv".
    sep : str
        file delimiter
    float_format : str, default None
        Decimal precision to use in writing output file as input to
        pd.DataFrame.to_csv(float_format=float_format). For example, use "%.3g" for 3
        decimal precision.
    compression_options : str or dict, default "infer"
        Contains compression options as input to
        pd.DataFrame.to_csv(compression=compression_options). pandas version >= 1.2.
        With "infer", a filename ending in ".gz" is gzip-compressed, any other
        filename is not, and file-like objects are gzip-compressed. None means no
        compression; it raises a ValueError for a CSV filename ending in ".gz".

    Returns
    -------
    str
        returns output_filename

    Examples
    --------
    .. code-block:: python

        import pandas as pd
        from pycytominer.cyto_utils import output

        data_df = pd.concat(
            [
                pd.DataFrame(
                    {
                        "Metadata_Plate": "X",
                        "Metadata_Well": "a",
                        "Cells_x": [0.1, 0.3, 0.8],
                        "Nuclei_y": [0.5, 0.3, 0.1],
                    }
                ),
                pd.DataFrame(
                    {
                        "Metadata_Plate": "X",
                        "Metadata_Well": "b",
                        "Cells_x": [0.4, 0.2, -0.5],
                        "Nuclei_y": [-0.8, 1.2, -0.5],
                    }
                ),
            ]
        ).reset_index(drop=True)

        output_file = "test.csv.gz"
        output(
            df=data_df,
            output_filename=output_file,
            sep=",",
            compression_options={"method": "gzip", "mtime": 1},
            float_format=None,
        )
    """
    # check if the output is .csv.gz and compression is specified, validate the compression method
    check_gz_compression(output_filename, output_type, compression_options)

    # file-like objects (e.g. BytesIO) have no filename and so no suffix
    is_path = isinstance(output_filename, (str, os.PathLike))
    suffix = pathlib.Path(output_filename).suffix.lower() if is_path else ""

    # if no output_type is specified, infer from the suffix of the output_filename;
    # file-like objects have no name to infer from, so they stay CSV
    if output_type is None:
        output_type = SUFFIX_OUTPUT_TYPES.get(suffix, "parquet" if is_path else "csv")

    # if the output is .csv check if compression is specified
    if output_type == "csv":
        # if the output is .csv.gz and compression is specified, validate the compression method
        if suffix == ".gz" and compression_options == "infer":
            compression_options = GZIP_OPTIONS

        # if the output is .csv and compression is specified, validate the compression method
        elif compression_options == "infer":
            compression_options = None if is_path else GZIP_OPTIONS

        # setting compression options
        compression_options = set_compression_method(compression=compression_options)

        df.to_csv(
            path_or_buf=output_filename,
            sep=sep,
            index=False,
            float_format=float_format,
            compression=compression_options,
        )

    elif output_type == "parquet":
        # note: compression options will be validated against pd.DataFrame.to_parquet options
        # raising errors and tested through Pandas, PyArrow, etc. as necessary.
        df.to_parquet(path=output_filename, compression="snappy")

    # anndata branch for `anndata_h5ad` and `anndata_zarr`
    elif "anndata" in output_type:
        from pycytominer.cyto_utils.anndata_utils import write_anndata

        output_filename = write_anndata(
            df=df, output_filename=output_filename, output_type=output_type
        )

    return output_filename


def check_gz_compression(
    output_filename: Any,
    output_type: Optional[str],
    compression_options: Optional[Union[str, dict[str, Any]]],
) -> None:
    """Raise a ValueError if a CSV file named ".gz" would be written uncompressed.

    pandas and load_profiles() pick the reader from the filename, so such a file
    could not be read back. Call this before any compute to fail early.

    Parameters
    ----------
    output_filename : str, os.PathLike or file-like
        location of file to write
    output_type : str, optional
        type of output file to create, as passed to output()
    compression_options : str or dict, optional
        compression options, as passed to output()
    """
    # only check if the output is a path and ends in ".gz" file-like objects
    # have no suffix
    if not isinstance(output_filename, (str, os.PathLike)):
        return
    if pathlib.Path(output_filename).suffix.lower() != ".gz":
        return

    # set method to value of compression_options["method"] if compression_options 
    # is a dict, else set method to compression_options
    method = (
        compression_options.get("method") 
        if isinstance(compression_options, dict)
        else compression_options
    )

    # check selected method options
    # raise ValueError if output_type is None or "csv" and method is None
    if output_type in (None, "csv") and method is None:
        raise ValueError(
            f"{output_filename} ends in '.gz' but compression_options turns compression off. "
            'Use compression_options="infer" or "gzip", or remove ".gz" from the filename.'
        )


def set_compression_method(compression: Optional[Union[str, dict]]) -> dict[str, Any]:
    """Set the compression options

    Parameters
    ----------
    compression : str or dict
        Contains compression options as input to
        pd.DataFrame.to_csv(compression=compression_options). pandas version >= 1.2.

    Returns
    -------
    compression, dict
        A formated dictionary expected by output()
    """

    if compression is None:
        compression = {"method": None}

    if isinstance(compression, str):
        compression = {"method": compression}

    check_compression_method(compression["method"])
    return compression


def check_compression_method(compression: str):
    """Ensure compression options are set properly

    Parameters
    ----------
    compression : str
        The category of compression options available

    Returns
    -------
    None
        Asserts available options
    """
    if compression not in COMPRESS_OPTIONS:
        raise ValueError(
            f"{compression} is not supported, select one of {COMPRESS_OPTIONS}"
        )
