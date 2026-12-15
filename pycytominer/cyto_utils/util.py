"""
Miscellaneous utility functions
"""

import inspect
import os
import warnings
from functools import wraps
from typing import Callable, Literal, Union, cast

import numpy as np
import pandas as pd

from pycytominer.cyto_utils.deprecation import deprecate_renamed_parameter
from pycytominer.cyto_utils.features import convert_compartment_format_to_list
from pycytominer.cyto_utils.output import check_gz_compression, output

default_metadata_file = os.path.join(
    os.path.dirname(__file__), "..", "data", "metadata_feature_dictionary.txt"
)

# profiles (rows) summed at a time by _pearson_with_missing_values, so that
# single-cell profiles need little extra memory
_CORRELATION_BLOCK_ROWS = 10_000


def get_default_compartments() -> list[str]:
    """Returns default compartments.

    Returns
    -------
    list of str
        Default compartments.

    """

    return ["cells", "cytoplasm", "nuclei"]


def check_compartments(compartments: Union[str, list[str]]):
    """Checks if the input compartments are noncanonical compartments.

    Parameters
    ----------
    compartments : list of str
        Input compartments.

    Returns
    -------
    None
        Nothing is returned.

    """

    default_compartments = get_default_compartments()

    compartments = convert_compartment_format_to_list(compartments)

    non_canonical_compartments = []
    for compartment in compartments:
        if compartment not in default_compartments:
            non_canonical_compartments.append(compartment)

    if len(non_canonical_compartments) > 0:
        warn_str = "Non-canonical compartment detected: {x}".format(
            x=", ".join(non_canonical_compartments)
        )
        warnings.warn(warn_str)


def load_known_metadata_dictionary(
    metadata_file: str = default_metadata_file,
) -> dict[str, list[str]]:
    """From a tab separated text file (two columns: ["compartment", "feature"]), load
    previously known metadata columns per compartment.

    Parameters
    ----------
    metadata_file : str
        File location of the metadata text file. Uses a default dictionary if you do not specify.

    Returns
    -------
    dict
        Compartment (keys) mappings to previously known metadata (values).

    """

    metadata_dict: dict[str, list[str]] = {}
    with open(metadata_file) as meta_fh:
        next(meta_fh)
        for line in meta_fh:
            compartment, feature = line.strip().split("\t")
            compartment = compartment.lower()
            if compartment in metadata_dict:
                metadata_dict[compartment].append(feature)
            else:
                metadata_dict[compartment] = [feature]

    return metadata_dict


def check_correlation_method(method: str) -> Literal["pearson", "kendall", "spearman"]:
    """Confirm that the input method is currently supported.

    Parameters
    ----------
    method : str
        The correlation metric to use.

    Returns
    -------
    str
        Correctly formatted correlation method.

    """

    method = method.lower()
    avail_methods = ["pearson", "spearman", "kendall"]

    if method not in avail_methods:
        raise ValueError(
            f"method {method} not supported, select one of {avail_methods}"
        )

    return cast(Literal["pearson", "kendall", "spearman"], method)


def check_aggregate_operation(operation: str) -> str:
    """Confirm that the input operation for aggregation is currently supported.

    Parameters
    ----------
    operation : str
        Aggregation operation to provide.

    Returns
    -------
    str
        Correctly formatted operation method.

    """

    operation = operation.lower()
    avail_ops = ["mean", "median"]

    if operation not in avail_ops:
        raise ValueError(
            f"operation {operation} not supported, select one of {avail_ops}"
        )

    return operation


def check_consensus_operation(operation: str) -> str:
    """Confirm that the input operation for consensus is currently supported.

    Parameters
    ----------
    operation: str
        Consensus operation to provide.

    Returns
    -------
    str
        Correctly formatted operation method.

    """

    operation = operation.lower()
    avail_ops = ["modz"]  # All aggregation operations are also supported

    try:
        operation = check_aggregate_operation(operation)

    except ValueError:
        if operation not in avail_ops:
            raise ValueError(
                f"operation {operation} not supported, select one of {avail_ops} or see aggregate.py"
            )

    return operation


def write_to_file_if_user_specifies_output_details(
    func: Callable[..., Union[pd.DataFrame, str]],
) -> Callable[..., Union[pd.DataFrame, str]]:
    """Decorate a function to optionally write its output to disk.

    The decorator intercepts common output-related keyword arguments
    (``output_file``, ``output_type``, ``compression_options``, ``float_format``)
    from the decorated function call. The wrapped function should return a
    :class:`pandas.DataFrame` when ``output_file`` is provided; the DataFrame is
    written using :func:`pycytominer.cyto_utils.output` and the resulting path is
    returned instead.
    """

    signature = inspect.signature(func)

    # wraps the function to preserve docstring and function name
    @wraps(func)
    def wrapper(*args, **kwargs) -> Union[pd.DataFrame, str]:
        # bind the passed arguments to the function's signature
        bound_arguments = signature.bind_partial(*args, **kwargs)
        # fill in default values for missing arguments
        bound_arguments.apply_defaults()

        # extract output-related arguments
        output_file = bound_arguments.arguments.pop("output_file", None)
        output_type = bound_arguments.arguments.pop("output_type", None)
        compression_options = bound_arguments.arguments.pop(
            "compression_options", "infer"
        )
        float_format = bound_arguments.arguments.pop("float_format", None)

        # fail before the compute, not after it
        if output_file is not None:
            check_gz_compression(output_file, output_type, compression_options)

        # call the original function with the remaining arguments
        result = func(**bound_arguments.arguments)

        # if no output file is specified, return the DataFrame directly
        if output_file is None:
            return result

        # write the DataFrame to file and return the file path
        return output(
            # note: we cast here because mypy cannot
            # infer that result is a DataFrame (not str)
            df=cast(pd.DataFrame, result),
            output_filename=output_file,
            output_type=output_type,
            compression_options=compression_options,
            float_format=float_format,
        )

    return wrapper


def check_fields_of_view_format(
    fields_of_view: Union[str, list[int]],
) -> Union[str, list[int]]:
    """Confirm that the input fields of view is valid.

    Parameters
    ----------
    fields_of_view : list of int
        List of integer fields of view.

    Returns
    -------
    str or list of int
        Correctly formatted fields_of_view variable.

    """

    if fields_of_view != "all":
        if isinstance(fields_of_view, list):
            if all(isinstance(x, int) for x in fields_of_view):
                return fields_of_view
            else:
                try:
                    return list(map(int, fields_of_view))
                except ValueError:
                    raise TypeError(
                        "Variables of type int expected, however some of the input fields of view are not integers."
                    )
        else:
            raise TypeError(
                f"Variable of type list expected, however type {type(fields_of_view)} was passed."
            )
    else:
        return fields_of_view


def check_fields_of_view(
    data_fields_of_view: list[int], input_fields_of_view: list[int]
):
    """Confirm that the input list of fields of view is a subset of the list of fields of view in the image table.

    Parameters
    ----------
    data_fields_of_view : list of int
        Fields of view in the image table.
    input_fields_of_view : list of int
        Input fields of view.

    Returns
    -------
    None
        Nothing is returned.

    """

    if not len(list(np.intersect1d(data_fields_of_view, input_fields_of_view))) == len(
        input_fields_of_view
    ):
        raise ValueError(
            "Some of the input fields of view are not present in the image table."
        )


def check_image_features(image_features: list[str], image_columns: list[str]):
    """Confirm that the input list of image features are present in the image table

    Parameters
    ----------
    image_features: list of str
        Input image features to extract from the image table.
    image_columns: list of str
        Columns in the image table

    Returns
    -------
    None
        Nothing is returned.
    """

    if "Image" in list({img_col.split("_")[0] for img_col in image_columns}):
        # Image has already been prepended to most, but not all, columns
        level = 1
        image_columns = [x for x in image_columns if "_" in x]
    else:
        level = 0

    if not all(
        feature in list({img_col.split("_")[level] for img_col in image_columns})
        for feature in image_features
    ):
        raise ValueError(
            "Some of the input image features are not present in the image table."
        )


def extract_image_features(
    image_feature_categories: list[str],
    image_df: pd.DataFrame,
    image_cols: list[str],
    strata: list[str],
) -> pd.DataFrame:
    """Confirm that the input list of image features categories are present in the image table and then extract those features.

    Parameters
    ----------
    image_feature_categories : list of str
        Input image feature groups to extract from the image table.
    image_df : pd.DataFrame
        Image dataframe.
    image_cols : list of str
        Columns to select from the image table.
    strata :  list of str
        The columns to groupby and aggregate single cells.

    Returns
    -------
    image_features_df : pd.DataFrame
        Dataframe with extracted image features.

    """

    # Check if the input image feature groups are valid.
    check_image_features(image_feature_categories, list(image_df.columns))

    # Extract Image features from image_feature_categories
    image_features = list(
        image_df.columns[
            image_df.columns.str.startswith(tuple(image_feature_categories))
        ]
    )

    image_features_df = image_df[image_features]

    image_features_df.columns = pd.Index([
        f"Image_{x}"
        if not x.startswith("Image_") and not x.startswith("Count_")
        else f"Metadata_{x}"
        if x.startswith("Count_")
        else x
        for x in image_features_df.columns
    ])

    # Add image_cols and strata to the dataframe
    image_features_df = pd.concat(
        [image_df[list(np.union1d(image_cols, strata))], image_features_df], axis=1
    )

    return image_features_df


def _pearson_with_missing_values(values: np.ndarray) -> np.ndarray:
    """Compute the Pearson correlation of each pair of morphological features.

    Each pair uses only the profiles where both features have a value. Matrix
    products compute all pairs at once, over blocks of
    ``_CORRELATION_BLOCK_ROWS`` profiles to limit memory.

    Parameters
    ----------
    values : np.ndarray
        Profiles (rows) by morphological features (columns), with NaN for a
        missing value. Remove metadata columns first. modz passes the transpose,
        so its columns are replicate profiles.

    Returns
    -------
    np.ndarray
        Symmetric features x features matrix, equal to
        ``DataFrame.corr(method="pearson")``. An entry is NaN when the two
        features share fewer than two profiles, or when one feature is constant
        over the shared profiles.
    """
    # Centering each feature keeps the sums small, and so the rounding errors.
    # A feature with the same value in every profile has that value as its
    # median, so it becomes exactly 0.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)  # a feature with no values
        center = np.nanmedian(values, axis=0)

    # Entry [i, j] of each sum is over the profiles where features i and j both
    # have a value
    n_features = values.shape[1]
    n, sum_x, sum_xx, sum_xy = (np.zeros((n_features, n_features)) for _ in range(4))
    for start in range(0, len(values), _CORRELATION_BLOCK_ROWS):

        # grab a block of profiles to limit memory usage. The block is centered,
        # so that the sums are small and so the rounding errors.
        block = values[start : start + _CORRELATION_BLOCK_ROWS]

        # compute the sums over the profiles where both features have a value.
        # A missing value adds 0 to the sums, and is not counted in n.
        present = ~np.isnan(block)
        x = np.where(present, block - center, 0.0)  # a missing value adds 0

        # convert present to float so that the matrix products below are float, not bool.
        present = present.astype(float)

        # compute the sums over the profiles where both features have a value.
        n += present.T @ present  # number of profiles shared by features i and j
        sum_x += x.T @ present  # sum of feature i
        sum_xx += (x * x).T @ present  # sum of squares of feature i
        sum_xy += x.T @ x  # sum of products of features i and j

    # Compute the correlation matrix from the sums.
    with np.errstate(divide="ignore", invalid="ignore"):
        covariance = sum_xy - sum_x * sum_x.T / n
        variance = sum_xx - sum_x**2 / n
        # A feature with the same value in all the profiles it shares with
        # another feature can keep a tiny rounding left-over (at most about 1e-12
        # of sum_xx) instead of 0. Make it NaN, as pandas does: else the
        # correlation is noise, or even infinite.
        variance[variance <= 1e-9 * sum_xx] = np.nan
        return covariance / np.sqrt(variance * variance.T)


@deprecate_renamed_parameter(old_name="population_df", new_name="profiles")
def get_pairwise_correlation(
    profiles: pd.DataFrame, method: str = "pearson"
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Given a population dataframe, calculate all pairwise correlations.

    Parameters
    ----------
    profiles : pd.DataFrame
        Includes metadata and observation features.
    method : str, default "pearson"
        Which correlation matrix to use to test cutoff.
    Returns
    -------
    tuple of (pd.DataFrame, pd.DataFrame)
        A tuple of two DataFrames. The first is a symmetrical correlation matrix.
        The second is a long format DataFrame of pairwise correlations, with the
        columns "pair_a", "pair_b" and "correlation". It holds each pair of
        columns once (the lower triangle of the matrix) and leaves out pairs
        whose correlation is NaN.
    """

    # Check that the input method is supported
    corrected_method: Literal["pearson", "kendall", "spearman"] = (
        check_correlation_method(method)
    )

    # Get a symmetrical correlation matrix. Use numpy for non NaN/Inf matrices:
    # it is much faster than DataFrame.corr and gives the same values to rounding.
    has_nan = np.any(np.isnan(profiles.values))
    has_inf = np.any(np.isinf(profiles.values))
    if corrected_method in ("pearson", "spearman") and not (has_nan or has_inf):
        pop_names = profiles.columns
        # Spearman is Pearson on ranks. Ties get their average rank, as in pandas.
        values = profiles.rank() if corrected_method == "spearman" else profiles

        # create correlation matrix using numpy corrcoef. A constant feature
        # divides by zero: keep the NaN result (as pandas does) without a warning.
        with np.errstate(divide="ignore", invalid="ignore"):
            data_cor_df = pd.DataFrame(
                np.corrcoef(values.transpose()), index=pop_names, columns=pop_names
            )
    elif corrected_method == "pearson" and not has_inf:
        # Missing values: the same values as pandas, but much faster
        data_cor_df = pd.DataFrame(
            _pearson_with_missing_values(profiles.to_numpy(dtype=float)),
            index=profiles.columns,
            columns=profiles.columns,
        )
    else:
        # Use pandas for Inf matrices, Kendall, and Spearman with NaN
        data_cor_df = profiles.corr(method=corrected_method)

    # Acquire pairwise correlations in a long format from the lower triangle:
    # each pair once, and no feature paired with itself. A pair without a
    # correlation (e.g. with a constant feature) is left out.
    correlation = data_cor_df.to_numpy()
    row, col = np.nonzero(np.tril(~np.isnan(correlation), k=-1))
    pairwise_df = pd.DataFrame(
        {
            "pair_a": data_cor_df.index[row],
            "pair_b": data_cor_df.columns[col],
            "correlation": correlation[row, col],
        },
        copy=False,  # the columns are new arrays: a copy only doubles the memory
    )

    return data_cor_df, pairwise_df
