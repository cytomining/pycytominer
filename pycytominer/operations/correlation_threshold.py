"""
Returns list of features such that no two features have a correlation greater than a
specified threshold
"""

from typing import Union

import numpy as np
import pandas as pd

from pycytominer.cyto_utils.deprecation import deprecate_renamed_parameter
from pycytominer.cyto_utils.features import infer_cp_features
from pycytominer.cyto_utils.util import (
    check_correlation_method,
    get_pairwise_correlation,
)


@deprecate_renamed_parameter(old_name="population_df", new_name="profiles")
def correlation_threshold(
    profiles: pd.DataFrame,
    features: Union[str, list[str]] = "infer",
    samples: str = "all",
    threshold: float = 0.9,
    method: str = "pearson",
) -> list[str]:
    """Exclude features that have correlations above a certain threshold

    Parameters
    ----------
    profiles : pd.DataFrame
        DataFrame that includes metadata and observation features.
    features : list, default "infer"
        A list of strings corresponding to feature measurement column names in the
        `profiles` DataFrame. All features listed must be found in `profiles`.
        Defaults to "infer". If "infer", then assume CellProfiler features are those
        prefixed with "Cells", "Nuclei", or "Cytoplasm".
    samples : str, default "all"
        List of samples to perform operation on. The function uses a pd.DataFrame.query()
        function, so you should  structure samples in this fashion. An example is
        "Metadata_treatment == 'control'" (include all quotes).
        If "all", use all samples to calculate.
    threshold : float, default 0.9
        Must be between (0, 1) to exclude features
    method : str, default "pearson"
        indicating which correlation metric to use to test cutoff

    Returns
    -------
    excluded_features : list of str
         List of features to exclude from the profiles.
    """

    # Checking if the provided correlation method is supported
    method = check_correlation_method(method)

    # Checking if the threshold is between 0 and 1
    if not 0 <= threshold <= 1:
        raise ValueError("threshold variable must be between (0 and 1)")

    # Subset dataframe and calculate correlation matrix across subset features
    # If samples is not 'all', then subset the dataframe
    if samples != "all":
        # Using pandas query to filter rows based on the conditions provided in the
        # samples parameter
        profiles = profiles.query(expr=samples)

    # Infer CellProfiler features if 'features' is set to 'infer'
    if features == "infer":
        # Infer CellProfiler features
        inferred_features = infer_cp_features(profiles)
    elif isinstance(features, list):
        inferred_features = features

    # Subset the DataFrame to only include the features of interest
    profiles = profiles.loc[:, inferred_features]

    # Get correlation matrix and lower triangle of pairwise correlations in long format
    data_cor_df, pairwise_df = get_pairwise_correlation(
        profiles=profiles, method=method
    )

    # Get absolute sum of correlation across features
    # The lower the index, the less correlation to the full data frame
    # We want to drop features with highest correlation, so drop higher index
    variable_cor_sum = data_cor_df.abs().sum().sort_values().index

    # And subset to only variable combinations that pass the threshold
    pairwise_df = pairwise_df.query("correlation > @threshold")

    # Return an empty list if nothing is over correlation threshold
    if pairwise_df.shape[0] == 0:
        return []

    # position of each feature in the sorted order; reversed so the first one wins
    position = {name: i for i, name in reversed(list(enumerate(variable_cor_sum)))}
    pair_a, pair_b = pairwise_df["pair_a"], pairwise_df["pair_b"]

    # of each pair, exclude the feature which comes later in the sorted order
    # (arrays rather than a per-row apply, which is slow with many pairs)
    excluded = np.where(
        pair_a.map(position).to_numpy() > pair_b.map(position).to_numpy(),
        pair_a,
        pair_b,
    )

    return list(set(excluded.tolist()))


def determine_high_cor_pair(
    correlation_row: pd.Series, sorted_correlation_pairs: pd.Index
) -> str:
    """Select highest correlated variable given a correlation row with columns:
    ["pair_a", "pair_b", "correlation"]. For use in a pandas.apply().

    Parameters
    ----------
    correlation_row : pd.Series
        Pandas series of the specific feature in the pairwise_df
    sorted_correlation_pairs : pd.Index
        A sorted object by total correlative sum to all other features

    Returns
    -------
    str
        The feature that has a lower total correlation sum with all other features
    """

    pair_a = correlation_row["pair_a"]
    pair_b = correlation_row["pair_b"]

    if (
        sorted_correlation_pairs.get_indexer_for(pd.Index([pair_a]))[0]
        > sorted_correlation_pairs.get_indexer_for(pd.Index([pair_b]))[0]
    ):
        return pair_a
    else:
        return pair_b
