"""
Utility function to compress output data
"""

import os
import pathlib
from typing import Any, Literal, Optional, Union

import pandas as pd

COMPRESS_OPTIONS = ["gzip", None]

# setting the suffixes to lowercase to avoid case sensitivity issues
SUFFIX_OUTPUT_TYPES: dict[
    str, Literal["csv", "parquet", "anndata_h5ad", "anndata_zarr"]
] = {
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
    compression_options: Optional[Union[str, dict[str, Any]]] = {
        "method": "gzip",
        "mtime": 1,
    },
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
        (".parquet", ".h5ad" or ".zarr", case-insensitive), otherwise "csv".
    sep : str
        file delimiter
    float_format : str, default None
        Decimal precision to use in writing output file as input to
        pd.DataFrame.to_csv(float_format=float_format). For example, use "%.3g" for 3
        decimal precision.
    compression_options : str or dict, default {"method": "gzip", "mtime": 1}
        Contains compression options as input to
        pd.DataFrame.to_csv(compression=compression_options). pandas version >= 1.2.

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

    if output_type is None:
        # seting suffix to lowercase to avoid case sensitivity issues
        suffix = (
            pathlib.Path(output_filename).suffix.lower()
            if isinstance(output_filename, (str, os.PathLike))
            else ""
        )
        output_type = SUFFIX_OUTPUT_TYPES.get(suffix, "csv")

    if output_type == "csv":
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
