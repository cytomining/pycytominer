"""
Utility function to manipulate cell profiler features
"""

from typing import Union

import pandas as pd

from pycytominer.cyto_utils.deprecation import deprecate_renamed_parameter


def label_compartment(
    cp_features: list[str], compartment: str, metadata_cols: list[str]
) -> list[str]:
    """Assign compartment label to each features as a prefix.

    Parameters
    ----------
    cp_features : list of str
        All features being used.
    compartment : str
       Measured compartment.
    metadata_cols : list
        Columns that should be considered metadata.

    Returns
    -------
    cp_features: list of str
        Recoded column names with appropriate metadata and compartment labels.
    """

    compartment = compartment.title()
    avail_compartments = ["Cells", "Cytoplasm", "Nuceli", "Image", "Barcode"]

    if compartment not in avail_compartments:
        raise ValueError(f"provide valid compartment. One of: {avail_compartments}")

    cp_features = [
        f"Metadata_{x}" if x in metadata_cols else f"{compartment}_{x}"
        for x in cp_features
    ]

    return cp_features


@deprecate_renamed_parameter(old_name="population_df", new_name="profiles")
def infer_cp_features(
    profiles: pd.DataFrame,
    compartments: Union[str, list[str]] = ["Cells", "Nuclei", "Cytoplasm"],
    metadata: bool = False,
    image_features: bool = False,
) -> list[str]:
    """Given CellProfiler output data read as a DataFrame, output feature column names as a list.

    Inferred feature columns will match expected CellProfiler prefixes (for
    example, ``Cells_``, ``Cytoplasm_``, and ``Nuclei_``). When
    ``image_features=True``, the function excludes non-numeric ``Image_*``
    columns from inferred features. This is important for use cases that
    combine profile features with image payload columns under the ``Image_*``
    prefix, such as OME-Arrow. The function also excludes columns with nested
    object values, even if they use a CellProfiler-like prefix.

    Parameters
    ----------
    profiles : pd.DataFrame
        DataFrame from which features are to be inferred.
    compartments : list of str, default ["Cells", "Nuclei", "Cytoplasm"]
        Compartments from which Cell Painting features were extracted. Values are
        title-cased before matching. A value that contains ``_``, such as the
        feature group ``Cells_RadialDistribution``, is also matched as typed.
    metadata : bool, default False
        Whether or not to infer metadata features.
        If metadata is set to True, find column names that begin with the `Metadata_` prefix.
        This convention is expected by CellProfiler defaults.
    image_features : bool, default False
        Whether or not to include ``Image_*`` columns in inferred features.
        When True, Pycytominer includes numeric image features alongside the
        default CellProfiler compartments, while still excluding non-numeric
        ``Image_*`` columns. This avoids treating image payload columns as
        profile features in data layouts that store both under the same
        ``Image_*`` prefix, such as OME-Arrow-backed tables.

    Returns
    -------
    features: list of str
        List of inferred Cell Painting feature column names.
    """

    compartments = convert_compartment_format_to_list(compartments)
    # title() breaks CamelCase feature groups, so also match those ("_") as typed
    prefixes = (
        *(x.title() for x in compartments),
        *(x for x in compartments if "_" in x),
    )

    if image_features:
        prefixes += ("Image",)

    features = []
    for col in profiles.columns.tolist():
        if not col.startswith(prefixes):
            continue

        # Exclude nested object payloads while allowing scalar object values.
        if profiles[col].dtype == "object":
            non_null_values = profiles[col].dropna()
            if any(not pd.api.types.is_scalar(value) for value in non_null_values):
                continue

        if col.startswith("Image_") and not pd.api.types.is_numeric_dtype(
            profiles[col]
        ):
            continue

        features.append(col)

    if metadata:
        features = profiles.columns[
            profiles.columns.str.startswith("Metadata_")
        ].tolist()

    if len(features) == 0:
        raise ValueError(
            "No features or metadata found. Pycytominer expects CellProfiler column names by default. "
            "If you're using non-CellProfiler data, please do not 'infer' features. "
            "Instead, check if the function has a `features` or `meta_features` parameter, and input column names manually."
        )

    return features


@deprecate_renamed_parameter(old_name="population_df", new_name="profiles")
def count_na_features(profiles: pd.DataFrame, features: list[str]) -> pd.DataFrame:
    """Given a population dataframe and features, count how many nas per feature.

    Parameters
    ----------
    profiles : pd.DataFrame
        DataFrame of profiles.
    features : list of str
        Features present in the population dataframe.

    Returns
    -------
    Dataframe of NA counts per feature
    """

    return pd.DataFrame(profiles.loc[:, features].isna().sum(), columns=["num_na"])


@deprecate_renamed_parameter(old_name="population_df", new_name="profiles")
def drop_outlier_features(
    profiles: pd.DataFrame,
    features: Union[str, list[str]] = "infer",
    samples: str = "all",
    outlier_cutoff: Union[int, float] = 500,
) -> list[str]:
    """Exclude a feature if its min or max absolute value is greater than the threshold.

    Parameters
    ----------
    profiles : pd.DataFrame
        DataFrame that includes metadata and observation features.
    features : list of str or str, default "infer"
        Features present in the population dataframe. If "infer",
        then assume CellProfiler feature conventions
        (start with ``Cells_``, ``Nuclei_``, or ``Cytoplasm_``)
    samples : str, default "all"
        List of samples to perform operation on. The function uses a pd.DataFrame.query()
        function, so you should  structure samples in this fashion. An example is
        "Metadata_treatment == 'control'" (include all quotes).
        If "all", use all samples to calculate.
    outlier_cutoff : int or float, default 500
        Threshold to remove features if absolute value is greater.
        See https://github.com/cytomining/pycytominer/issues/237 for details.

    Returns
    -------
    outlier_features: list of str
        Features greater than the threshold.
    """

    # Subset the DataFrame if specific samples are specified
    # If "all", use the entire DataFrame without subsetting
    if samples != "all":
        # Using pandas query to filter rows based on the conditions provided in the
        # samples parameter
        profiles = profiles.query(expr=samples)

    # Infer  CellProfiler features if 'features' is set to 'infer'
    if features == "infer":
        # Infer CellProfiler features
        feature_list: list[str] = infer_cp_features(profiles)

    else:
        # Subset the DataFrame to only include the features of interest
        # this would be more tailored to non-CellProfiler features
        feature_list = [features] if isinstance(features, str) else list(features)

    profiles = profiles.loc[:, feature_list]

    # Get the max and min values for each feature
    max_feature_values = profiles.max().abs()
    min_feature_values = profiles.min().abs()

    # Identify features with max or min values greater than the outlier cutoff
    outlier_features = max_feature_values[
        (max_feature_values > outlier_cutoff) | (min_feature_values > outlier_cutoff)
    ].index.tolist()

    return outlier_features


def convert_compartment_format_to_list(
    compartments: Union[list[str], str],
) -> list[str]:
    """Converts compartment to a list.

    Parameters
    ----------
    compartments : list of str or str
        Cell Painting compartment(s).

    Returns
    -------
    compartments : list of str
        List of Cell Painting compartments.
    """

    return compartments if isinstance(compartments, list) else [compartments]
