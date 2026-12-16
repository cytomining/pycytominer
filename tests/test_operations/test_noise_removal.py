import pandas as pd
import pytest

from pycytominer import feature_select
from pycytominer.operations import noise_removal


def _make_profiles() -> pd.DataFrame:
    return pd.DataFrame({
        "Metadata_plate": ["A", "A", "A", "A", "B", "B", "B", "B"],
        "Metadata_perturb": ["p1", "p1", "p2", "p2", "p1", "p1", "p2", "p2"],
        "Cells_clean": [1.0, 1.0, 5.0, 5.0, 1.0, 1.0, 5.0, 5.0],
        "Cells_noisy": [0.0, 10.0, 0.0, 10.0, 0.0, 10.0, 0.0, 10.0],
    })


def test_noise_removal_list_with_samples_query():
    """List perturbation groups must align with rows remaining after samples query."""
    df = _make_profiles()
    subset_groups = ["p1", "p1", "p2", "p2"]

    expected = noise_removal(
        profiles=df,
        noise_removal_perturb_groups="Metadata_perturb",
        samples="Metadata_plate == 'B'",
        noise_removal_stdev_cutoff=1.0,
    )
    actual = noise_removal(
        profiles=df,
        noise_removal_perturb_groups=subset_groups,
        samples="Metadata_plate == 'B'",
        noise_removal_stdev_cutoff=1.0,
    )

    assert expected == ["Cells_noisy"]
    assert actual == expected


@pytest.mark.parametrize(
    "sliced_df",
    [
        _make_profiles().iloc[1:],
        _make_profiles().set_index(pd.Index([f"row_{i}" for i in range(8)])),
    ],
    ids=["dropped_first_row", "string_index"],
)
def test_noise_removal_list_with_non_default_index(sliced_df: pd.DataFrame):
    """List perturbation groups must align positionally when index is not 0..n-1."""
    groups_list = sliced_df["Metadata_perturb"].tolist()

    expected = noise_removal(
        profiles=sliced_df,
        noise_removal_perturb_groups="Metadata_perturb",
        noise_removal_stdev_cutoff=1.0,
    )
    actual = noise_removal(
        profiles=sliced_df,
        noise_removal_perturb_groups=groups_list,
        noise_removal_stdev_cutoff=1.0,
    )

    assert expected == ["Cells_noisy"]
    assert actual == expected


def test_feature_select_noise_removal_list_with_samples():
    """feature_select with noise_removal list groups matches column-based grouping."""
    df = _make_profiles()

    res_col = feature_select(
        profiles=df,
        operation="noise_removal",
        samples="Metadata_plate == 'B'",
        noise_removal_perturb_groups="Metadata_perturb",
        noise_removal_stdev_cutoff=1.0,
    )
    res_list = feature_select(
        profiles=df,
        operation="noise_removal",
        samples="Metadata_plate == 'B'",
        noise_removal_perturb_groups=["p1", "p1", "p2", "p2"],
        noise_removal_stdev_cutoff=1.0,
    )

    pd.testing.assert_frame_equal(res_list, res_col)
    assert "Cells_noisy" not in res_list.columns
    assert "Cells_clean" in res_list.columns
