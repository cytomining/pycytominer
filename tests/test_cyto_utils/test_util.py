import os
import tempfile
import warnings
from typing import Any, Optional, Union

import numpy as np
import pandas as pd
import pytest

from pycytominer.cyto_utils.util import (
    check_aggregate_operation,
    check_compartments,
    check_consensus_operation,
    check_correlation_method,
    check_fields_of_view,
    check_fields_of_view_format,
    check_image_features,
    deprecate_renamed_parameter,
    extract_image_features,
    get_default_compartments,
    get_pairwise_correlation,
    load_known_metadata_dictionary,
    write_to_file_if_user_specifies_output_details,
)

tmpdir = tempfile.gettempdir()


def test_check_compartments():
    valid = ["cells"]
    assert check_compartments(valid) is None

    valid = ["CeLLs"]
    assert check_compartments(valid) is None

    valid = "cells"
    assert check_compartments(valid) is None

    valid = "CeLLs"
    assert check_compartments(valid) is None

    valid = ["cells", "nuclei", "cytoplasm"]
    assert check_compartments(valid) is None

    valid = ["CeLLs", "nucLEI", "CYTOplasm"]
    assert check_compartments(valid) is None


def test_check_compartments_not_valid():
    warnings.simplefilter("always")
    with warnings.catch_warnings(record=True) as w:
        not_valid = ["SOMETHING"]
        check_compartments(not_valid)
    assert issubclass(w[-1].category, UserWarning)
    assert "Non-canonical compartment detected: SOMETHING" in str(w[-1].message)

    with warnings.catch_warnings(record=True) as w:
        not_valid = "SOMETHING"  # Also works with strings
        check_compartments(not_valid)
    assert issubclass(w[-1].category, UserWarning)
    assert "Non-canonical compartment detected: SOMETHING" in str(w[-1].message)

    with warnings.catch_warnings(record=True) as w:
        not_valid = ["CelLs", "CytopLasM", "SOMETHING"]
        check_compartments(not_valid)
    assert issubclass(w[-1].category, UserWarning)
    assert "Non-canonical compartment detected: CelLs, CytopLasM, SOMETHING" in str(
        w[-1].message
    )

    with warnings.catch_warnings(record=True) as w:
        not_valid = ["CelLs", "CytopLasM", "SOMETHING", "NOTHING"]
        check_compartments(not_valid)
    assert issubclass(w[-1].category, UserWarning)
    assert (
        "Non-canonical compartment detected: CelLs, CytopLasM, SOMETHING, NOTHING"
        in str(w[-1].message)
    )


def test_get_default_compartments():
    default_comparments = get_default_compartments()
    assert default_comparments == ["cells", "cytoplasm", "nuclei"]


def test_load_known_metadata_dictionary():
    meta_cols = ["ObjectNumber", "ImageNumber", "TableNumber"]
    meta_df = pd.DataFrame({
        "compartment": ["cells"] * 3 + ["nuclei"] * 3 + ["cytoplasm"] * 3,
        "feature": meta_cols * 3,
    })

    metadata_file = os.path.join(tmpdir, "metadata_temp.txt")
    meta_df.to_csv(metadata_file, sep="\t", index=False)

    result = load_known_metadata_dictionary(metadata_file)

    expected_result = {
        "cells": meta_cols,
        "nuclei": meta_cols,
        "cytoplasm": meta_cols,
    }
    assert result == expected_result


def test_check_correlation_method():
    method = check_correlation_method(method="PeaRSon")
    expected_method = "pearson"

    assert method == expected_method

    with pytest.raises(ValueError) as nomethod:
        method = check_correlation_method(method="DOES NOT EXIST")

    assert "not supported, select one of" in str(nomethod.value)


def test_check_aggregate_operation_method():
    operation = check_aggregate_operation(operation="MEAn")
    expected_op = "mean"

    assert operation == expected_op

    with pytest.raises(ValueError) as nomethod:
        check_aggregate_operation(operation="DOES NOT EXIST")

    assert "not supported, select one of" in str(nomethod.value)


def test_check_consensus_operation_method():
    for test_operation in ["MeaN", "meDIAN", "modZ"]:
        operation = check_consensus_operation(operation=test_operation)
        expected_op = test_operation.lower()

        assert operation == expected_op

    with pytest.raises(ValueError) as nomethod:
        check_consensus_operation(operation="DOES NOT EXIST")

    assert "not supported, select one of" in str(nomethod.value)


def test_check_fields_of_view():
    data_fields_of_view = [1, 3, 4, 5]

    valid_input_fields_of_view = [1, 3, 4]
    assert check_fields_of_view(data_fields_of_view, valid_input_fields_of_view) is None

    valid_input_fields_of_view = [5, 4, 1]
    assert check_fields_of_view(data_fields_of_view, valid_input_fields_of_view) is None

    valid_input_fields_of_view = [4, 3, 1, 5]
    assert check_fields_of_view(data_fields_of_view, valid_input_fields_of_view) is None

    invalid_input_fields_of_view = [2, 6, 7]
    with pytest.raises(ValueError) as err:
        check_fields_of_view(data_fields_of_view, invalid_input_fields_of_view)
        assert (
            str(err)
            == "Some of the input fields of view are not present in the image table."
        )


def test_check_fields_of_view_format():
    valid_input_fields_of_view = "all"
    assert (
        check_fields_of_view_format(valid_input_fields_of_view)
        == valid_input_fields_of_view
    )

    valid_input_fields_of_view = ["1", 3, 4]
    assert check_fields_of_view_format(valid_input_fields_of_view) == [1, 3, 4]

    valid_input_fields_of_view = ["3", "1", "5"]  # valid but not recommended
    assert check_fields_of_view_format(valid_input_fields_of_view) == [3, 1, 5]

    invalid_input_fields_of_view = 1
    with pytest.raises(TypeError) as err:
        check_fields_of_view_format(invalid_input_fields_of_view)
        assert (
            str(err)
            == f"Variable of type list expected, however type {type(invalid_input_fields_of_view)} was passed."
        )

    invalid_input_fields_of_view = ["test", 2, 3]
    with pytest.raises(TypeError) as err:
        check_fields_of_view_format(invalid_input_fields_of_view)
        assert (
            str(err)
            == "Variables of type int expected, however some of the input fields of view are not integers."
        )


def test_check_image_features():
    data_image_cols = [
        "Count_Cells",
        "Granularity_1_Mito",
        "Texture_Variance_RNA_20_00",
        "Texture_InfoMeas2_DNA_5_02",
    ]

    valid_image_feature_groups = ["Count", "Granularity"]
    assert check_image_features(valid_image_feature_groups, data_image_cols) is None

    valid_image_feature_groups = ["Count", "Granularity", "Texture"]
    assert check_image_features(valid_image_feature_groups, data_image_cols) is None

    invalid_image_feature_groups = ["Count", "IncorrectFeatureGroup"]
    with pytest.raises(ValueError) as err:
        check_image_features(invalid_image_feature_groups, data_image_cols)
        assert (
            str(err)
            == "Some of the input image features are not present in the image table."
        )


def test_check_image_features_image_table():
    data_image_cols = [
        "Metadata_Count_Cells",
        "Image_Granularity_1_Mito",
        "Image_Texture_Variance_RNA_20_00",
        "Image_Texture_InfoMeas2_DNA_5_02",
    ]

    valid_image_feature_groups = ["Count", "Granularity"]
    assert check_image_features(valid_image_feature_groups, data_image_cols) is None

    valid_image_feature_groups = ["Count", "Granularity", "Texture"]
    assert check_image_features(valid_image_feature_groups, data_image_cols) is None

    invalid_image_feature_groups = ["Count", "IncorrectFeatureGroup"]
    with pytest.raises(ValueError) as err:
        check_image_features(invalid_image_feature_groups, data_image_cols)
        assert (
            str(err)
            == "Some of the input image features are not present in the image table."
        )


def test_extract_image_features():
    image_df = pd.DataFrame({
        "TableNumber": ["x_hash", "y_hash"],
        "ImageNumber": ["x", "y"],
        "Metadata_Plate": ["plate", "plate"],
        "Metadata_Well": ["A01", "A01"],
        "Count_Cells": [50, 50],
        "Granularity_1_Mito": [3.0, 4.0],
        "Texture_Variance_RNA_20_00": [12.0, 14.0],
        "Texture_InfoMeas2_DNA_5_02": [5.0, 1.0],
        "ImageQuality_XX_YY_ZZ": [10, 20],
    })

    image_feature_categories = ["Count", "Granularity", "ImageQuality"]

    expected_result = pd.DataFrame({
        "TableNumber": ["x_hash", "y_hash"],
        "ImageNumber": ["x", "y"],
        "Metadata_Plate": ["plate", "plate"],
        "Metadata_Well": ["A01", "A01"],
        "Metadata_Count_Cells": [50, 50],
        "Image_Granularity_1_Mito": [3.0, 4.0],
        "Image_ImageQuality_XX_YY_ZZ": [10, 20],
    })

    result = extract_image_features(
        image_feature_categories,
        image_df,
        ["TableNumber", "ImageNumber"],
        ["Metadata_Plate", "Metadata_Well"],
    )

    pd.testing.assert_frame_equal(
        expected_result.sort_index(axis=1), result.sort_index(axis=1)
    )


def _assert_pairwise_corr_helper(data_df, expected_result):
    """Assert `get_pairwise_correlation` and `pd.DataFrame.corr` get the same
    output. It also checks if the first correlation value match the `expected_result`.
    """
    cor_df, pair_df = get_pairwise_correlation(data_df, method="pearson")

    pd.testing.assert_frame_equal(cor_df, data_df.corr(method="pearson"))

    x_y_cor = pair_df.query("correlation != 0").round(1).correlation.values[0]
    assert x_y_cor == expected_result


def test_get_pairwise_correlation():
    data_df = pd.concat([
        pd.DataFrame({"x": [1, 3, 8], "y": [5, 3, 1]}),
        pd.DataFrame({"x": [1, 3, 5], "y": [8, 3, 1]}),
    ]).reset_index(drop=True)
    expected_result = -0.8
    _assert_pairwise_corr_helper(data_df, expected_result)


def test_pairwise_corr_with_nan():
    data_df = pd.concat([
        pd.DataFrame({"x": [1, 3, 8, 3], "y": [5, 3, 1, None]}),
        pd.DataFrame({"x": [1, 3, 5, None], "y": [8, 3, 1, 3]}),
    ]).reset_index(drop=True)

    expected_result = -0.8
    _assert_pairwise_corr_helper(data_df, expected_result)


def test_pairwise_corr_with_inf():
    data_df = pd.concat([
        pd.DataFrame({"x": [1, 3, 8, 3], "y": [5, 3, 1, float("inf")]}),
        pd.DataFrame({"x": [1, 3, 5, float("inf")], "y": [8, 3, 1, 3]}),
    ]).reset_index(drop=True)

    expected_result = -0.8
    _assert_pairwise_corr_helper(data_df, expected_result)


@pytest.mark.parametrize("method", ["pearson", "spearman", "kendall"])
@pytest.mark.parametrize(
    "case",
    [
        "plain",
        "ties",
        "missing_values",
        "constant",
        "duplicate_name",
        "missing_constant",
        "missing_constant_where_other_present",
        "missing_one_shared_row",
        "missing_all",
        "missing_large_values",
    ],
)
def test_get_pairwise_correlation_matches_pandas(case: str, method: str):
    """The matrix must equal `DataFrame.corr`, and the pair table must be its
    lower triangle (each pair once, no self-pairs) without NaN correlations.
    """
    # setting randomy seed
    rng = np.random.default_rng(0)

    # 3 hidden factors give correlated features, as in CellProfiler data
    values = rng.normal(size=(30, 3)) @ rng.normal(size=(3, 8))
    values += 0.5 * rng.normal(size=values.shape)
    data_df = pd.DataFrame(values, columns=[f"Cells_f{i}" for i in range(8)])

    # check for different cases this allows us to test for different edge
    # cases, such as ties, missing values, constant features, and duplicate names
    if case == "ties":
        data_df = data_df.round(0)
    elif case == "missing_values":
        data_df.iloc[::7, ::3] = np.nan
    elif case == "constant":
        data_df["Cells_constant"] = 1.0
    elif case == "duplicate_name":
        data_df = pd.concat([data_df, data_df[["Cells_f0"]]], axis=1)

    # cases with missing values: pandas correlates each pair of features over
    # the profiles (rows) where both features have a value
    if case.startswith("missing_") and case != "missing_values":
        data_df.iloc[::7, ::3] = np.nan
    if case == "missing_constant":
        # 0.1 has no exact binary form, so a mean of it is not exactly 0.1
        data_df["Cells_constant"] = 0.1
        data_df.loc[::5, "Cells_constant"] = np.nan
    elif case == "missing_constant_where_other_present":
        # Cells_f1 varies only in the profiles where Cells_f0 is missing
        data_df.loc[data_df["Cells_f0"].notna(), "Cells_f1"] = 0.3
    elif case == "missing_one_shared_row":
        if method == "kendall":
            pytest.skip("pandas Kendall gives a SciPy warning for a 1-row pair")
        data_df.loc[15:, "Cells_f1"] = np.nan  # Cells_f1 in profiles 0 to 14
        data_df.loc[:13, "Cells_f2"] = np.nan  # Cells_f2 in profiles 14 to 29
    elif case == "missing_all":
        data_df["Cells_empty"] = np.nan
    elif case == "missing_large_values":
        # large values with a small spread, such as an area in pixels
        data_df += 1e6

    # a constant feature has no correlation: NaN, and no warning for the caller
    with warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        cor_df, pair_df = get_pairwise_correlation(data_df, method=method)
    # pandas loses about 1e-11 on large values. Shifting them back gives the same
    # correlation, and it is exact in floating point, so it is the reference.
    reference_df = data_df - 1e6 if case == "missing_large_values" else data_df
    expected_cor = reference_df.corr(method=method).to_numpy()

    # rtol: numpy and pandas sum in a different order, so the last digits differ
    # this sets the test to pass as long as the values are equal to 10 decimal places
    np.testing.assert_allclose(cor_df.to_numpy(), expected_cor, rtol=1e-10)
    assert cor_df.index.equals(data_df.columns)
    assert cor_df.columns.equals(data_df.columns)

    # reference pair table: one pair at a time, in row-by-row order
    names = list(data_df.columns)
    expected_pairs = [
        (names[row], names[col], expected_cor[row, col])
        for row in range(len(names))
        for col in range(row)
        if not np.isnan(expected_cor[row, col])
    ]

    # checking for the pair table to be correct, with the right columns, index, and values
    assert pair_df.columns.tolist() == ["pair_a", "pair_b", "correlation"]
    assert pair_df.index.equals(pd.RangeIndex(len(expected_pairs)))
    assert pair_df["pair_a"].tolist() == [pair[0] for pair in expected_pairs]
    assert pair_df["pair_b"].tolist() == [pair[1] for pair in expected_pairs]
    np.testing.assert_allclose(
        pair_df["correlation"], [pair[2] for pair in expected_pairs], rtol=1e-10
    )


def test_get_pairwise_correlation_missing_values_in_row_blocks(monkeypatch):
    """With missing values, the profiles (rows) are summed in blocks so that
    single-cell profiles fit in memory. The block size must not change the result.
    """
    rng = np.random.default_rng(0)
    values = rng.normal(size=(50, 3)) @ rng.normal(size=(3, 6))
    values[rng.random(values.shape) < 0.1] = np.nan
    data_df = pd.DataFrame(values, columns=[f"Cells_f{i}" for i in range(6)])

    # 50 profiles in blocks of 7: 7 full blocks and 1 block of 1 profile
    monkeypatch.setattr(
        "pycytominer.cyto_utils.util._CORRELATION_BLOCK_ROWS", 7, raising=True
    )
    cor_df, _ = get_pairwise_correlation(data_df, method="pearson")

    # rtol: the blocks are summed in a different order than pandas sums
    np.testing.assert_allclose(cor_df.to_numpy(), data_df.corr().to_numpy(), rtol=1e-10)


def test_get_pairwise_correlation_small_spread_far_from_median():
    """A pair whose shared profiles vary little but sit far from the median
    must keep its correlation (here 1), not become NaN and leave pairwise_df.
    """
    data_df = pd.DataFrame({
        "Cells_x": [0, 0, 0, 1e6, 1e6 + 1],
        "Cells_y": [np.nan, np.nan, np.nan, 0, 1],
    })
    cor_df, pair_df = get_pairwise_correlation(data_df, method="pearson")

    np.testing.assert_allclose(cor_df.to_numpy(), data_df.corr().to_numpy())
    assert pair_df[["pair_a", "pair_b"]].values.tolist() == [["Cells_y", "Cells_x"]]
    np.testing.assert_allclose(pair_df["correlation"], [1.0])


def test_pairwise_corr_with_inf_and_nan():
    data_df = pd.concat([
        pd.DataFrame({"x": [1, 3, 8, 3], "y": [5, 3, 1, None]}),
        pd.DataFrame({"x": [1, 3, 5, float("inf")], "y": [8, 3, 1, 3]}),
    ]).reset_index(drop=True)

    expected_result = -0.8
    _assert_pairwise_corr_helper(data_df, expected_result)


def test_write_to_file_if_user_specifies_output_details(tmpdir):
    """
    Test for write_to_file_if_user_specifies_output_details
    """

    @write_to_file_if_user_specifies_output_details
    def sample_function(
        data: pd.DataFrame,
        output_file: Optional[str] = None,
        output_type: Optional[str] = "csv",
        compression_options: Optional[Union[str, dict[str, Any]]] = None,
        float_format: Optional[str] = None,
    ) -> pd.DataFrame:
        # Simple function that returns the input DataFrame
        return data

    # Create a sample DataFrame
    sample_df = pd.DataFrame({"A": [1, 2, 3], "B": [4, 5, 6]})

    # Test case 1: No output file specified, should return DataFrame
    result_df = sample_function(data=sample_df)
    pd.testing.assert_frame_equal(result_df, sample_df)

    # Test case 2: Output file specified, should write to file and return file path
    output_file_path = os.path.join(tmpdir, "output.csv")
    returned_path = sample_function(data=sample_df, output_file=output_file_path)

    assert returned_path == output_file_path
    assert os.path.exists(output_file_path)

    # Read back the file and check contents
    written_df = pd.read_csv(output_file_path)
    pd.testing.assert_frame_equal(written_df, sample_df)


def test_deprecate_renamed_parameter():
    """
    Testing deprecate_renamed_parameter decorator
    """

    @deprecate_renamed_parameter(old_name="old", new_name="new")
    def sample_function(new: int, other: int = 0) -> int:
        return new + other

    # Test case 1: New keyword and positional calls do not warn
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert sample_function(new=1) == 1
        assert sample_function(1, other=2) == 3

    # Test case 2: Old keyword is forwarded to the new one with a warning
    with pytest.warns(DeprecationWarning, match="`old` parameter in sample_function"):
        assert sample_function(old=1, other=2) == 3

    # Test case 3: Passing both names is ambiguous
    with pytest.raises(TypeError, match="both `old` and `new`"):
        sample_function(old=1, new=2)

    # The decorator preserves the wrapped function's metadata
    assert sample_function.__name__ == "sample_function"
