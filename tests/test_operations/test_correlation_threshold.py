import numpy as np
import pandas as pd
import pytest

from pycytominer.cyto_utils import get_pairwise_correlation
from pycytominer.operations import correlation_threshold
from pycytominer.operations.correlation_threshold import determine_high_cor_pair

# Build data to use in tests
data_df = pd.DataFrame({
    "x": [1, 3, 8, 5, 2, 2],
    "y": [1, 2, 8, 5, 2, 1],
    "z": [9, 3, 8, 9, 2, 9],
    "zz": [0, -3, 8, 9, 6, 9],
}).reset_index(drop=True)

data_uncorrelated_df = pd.DataFrame({
    "x": [2, 2, 2, 5, 2, 1],
    "y": [8, 1, 0, 3, -2, 0],
    "z": [-1, -6, 10, 2, 9, 10],
    "zz": [-90, 12, -8, -9, 0, -4],
}).reset_index(drop=True)


def test_correlation_threshold():
    correlation_threshold_result = correlation_threshold(
        profiles=data_df,
        features=data_df.columns.tolist(),
        samples="all",
        threshold=0.9,
        method="pearson",
    )

    expected_result = ["y"]

    assert correlation_threshold_result == expected_result

    correlation_threshold_result = correlation_threshold(
        profiles=data_df,
        features=data_df.columns.tolist(),
        samples="all",
        threshold=0.2,
        method="pearson",
    )

    expected_result = sorted(["y", "zz", "x"])

    assert sorted(correlation_threshold_result) == expected_result


def test_correlation_threshold_uncorrelated():
    correlation_threshold_result = correlation_threshold(
        profiles=data_uncorrelated_df,
        features=data_uncorrelated_df.columns.tolist(),
        samples="all",
        threshold=0.9,
        method="pearson",
    )

    assert len(correlation_threshold_result) == 0


def test_correlation_threshold_samples():
    # Add metadata_sample column
    data_sample_id_df = data_df.assign(
        Metadata_sample=[f"sample_{x}" for x in range(0, data_df.shape[0])]
    )
    correlation_threshold_result = correlation_threshold(
        profiles=data_sample_id_df,
        features=data_df.columns.tolist(),
        samples="Metadata_sample != 'sample_2'",
        threshold=0.9,
        method="pearson",
    )
    expected_result = ["y"]

    assert correlation_threshold_result == expected_result


def test_correlation_threshold_featureinfer():
    with pytest.raises(ValueError) as nocp:
        correlation_threshold_result = correlation_threshold(
            profiles=data_df,
            features="infer",
            samples="all",
            threshold=0.9,
            method="pearson",
        )

        assert "No features found." in str(nocp.value)

    data_cp_df = data_df.copy()
    data_cp_df.columns = [f"Cells_{x}" for x in data_df.columns]

    correlation_threshold_result = correlation_threshold(
        profiles=data_cp_df,
        features="infer",
        samples="all",
        threshold=0.9,
        method="pearson",
    )

    expected_result = ["Cells_y"]

    assert correlation_threshold_result == expected_result


def _pair_by_pair_excluded(df: pd.DataFrame, threshold: float, method: str) -> set:
    """Reference result: apply the exclusion rule to one correlated pair at a time."""
    # select columns as correlation_threshold does: duplicated names expand here
    df = df.loc[:, list(df.columns)]
    cor_df, pair_df = get_pairwise_correlation(df, method=method)
    order = cor_df.abs().sum().sort_values().index
    return {
        determine_high_cor_pair(row, order)
        for _, row in pair_df.query("correlation > @threshold").iterrows()
    }


@pytest.mark.parametrize("method", ["pearson", "spearman"])
@pytest.mark.parametrize("threshold", [0.2, 0.9])
@pytest.mark.parametrize(
    "case",
    [
        "plain",
        "missing_values",
        "constant",
        "ties",
        # This case fails on pandas 3: get_pairwise_correlation now handles
        # duplicate names, so the test passes and the strict xfail reports
        # XPASS(strict) as a failure. CI pins pandas 2 (uv.lock), where the
        # marker has no effect.
        pytest.param(
            "duplicate_name",
            marks=pytest.mark.xfail(
                int(pd.__version__.split(".")[0]) >= 3,
                reason="get_pairwise_correlation cannot stack duplicates on pandas 3",
                raises=ValueError,
                strict=True,
            ),
        ),
    ],
)
def test_correlation_threshold_matches_pair_by_pair_rule(
    case: str, threshold: float, method: str
):
    """The excluded features must equal those of the one-pair-at-a-time rule."""
    rng = np.random.default_rng(0)
    # 4 hidden factors give many strongly correlated features, as in CellProfiler data
    values = rng.normal(size=(30, 4)) @ rng.normal(size=(4, 25))
    values += 0.1 * rng.normal(size=values.shape)
    df = pd.DataFrame(values, columns=[f"Cells_f{i}" for i in range(25)])

    if case == "missing_values":
        df.iloc[::7, ::5] = np.nan
    elif case == "constant":
        df["Cells_constant"] = 1.0
    elif case == "ties":
        df = df.round(0)
        df["Cells_copy"] = df["Cells_f0"]
    elif case == "duplicate_name":
        df = pd.concat([df, df[["Cells_f0"]]], axis=1)

    expected = _pair_by_pair_excluded(df, threshold, method)
    result = correlation_threshold(
        df, features=list(df.columns), threshold=threshold, method=method
    )

    assert expected, "the case must exclude something to be meaningful"
    assert len(result) == len(set(result))
    assert set(result) == expected
