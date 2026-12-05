import pandas as pd
import pytest

from pycytominer.cyto_utils.features import infer_cp_features

data_df = pd.DataFrame(
    {
        "Cells_Something_Something": [1, 3, 8, 5, 2, 2],
        "Cytoplasm_Something_Something": [1, 3, 8, 5, 2, 2],
        "Metadata_Something_Something": [1, 3, 8, 5, 2, 2],
        "Nuclei_Correlation_Manders_AGP_DNA": [1, 3, 8, 5, 2, 2],
        "Nuclei_Correlation_RWC_ER_RNA": [9, 3, 8, 9, 2, 9],
        "CElls_somethingwrong": [9, 3, 8, 9, 2, 9],
        "Nothing_somethingwrong": [9, 3, 8, 9, 2, 9],
        "": [9, 3, 8, 9, 2, 9],
        "dont pick me": [9, 3, 8, 9, 2, 9],
        "Image_Feature_1": [4, 7, 9, 2, 3, 1],
        "Image_Feature_2": [10, 4, 6, 1, 4, 5],
    }
).reset_index(drop=True)


non_cp_data_df = pd.DataFrame(
    {
        "x": [1, 3, 8, 5, 2, 2],
        "y": [1, 2, 8, 5, 2, 1],
        "z": [9, 3, 8, 9, 2, 9],
        "zz": [0, -3, 8, 9, 6, 9],
    }
).reset_index(drop=True)


def test_feature_infer():
    features = infer_cp_features(profiles=data_df)
    expected = [
        "Cells_Something_Something",
        "Cytoplasm_Something_Something",
        "Nuclei_Correlation_Manders_AGP_DNA",
        "Nuclei_Correlation_RWC_ER_RNA",
    ]

    assert features == expected


def test_feature_infer_nocp():
    with pytest.raises(ValueError) as nocp:
        infer_cp_features(profiles=non_cp_data_df)

    assert "No features or metadata found." in str(nocp.value)


def test_metadata_feature_infer():
    features = infer_cp_features(profiles=data_df, metadata=True)
    expected = ["Metadata_Something_Something"]

    assert features == expected


def test_feature_infer_compartments():
    features = infer_cp_features(profiles=data_df, compartments=["CElls"])
    expected = ["Cells_Something_Something"]

    features2 = infer_cp_features(profiles=data_df, compartments=["nothing"])
    expected2 = ["Nothing_somethingwrong"]

    assert features == expected
    assert features2 == expected2


def test_feature_infer_feature_group_compartment():
    """Testing that a feature group compartment is matched as typed, while a
    plain compartment is still matched as title-cased."""

    # creating df with title case and camel case feature group compartments
    profiles = pd.DataFrame(
        {
            "Cytoplasm_RadialDistribution_FracAtD_DNA": [1.0],
            "Cytoplasm_Texture_Contrast_DNA": [1.0],
            "Cells_RadialDistribution_FracAtD_DNA": [1.0],
        }
    )

    # a CamelCase feature group is matched as typed; a plain compartment still works
    # (test_feature_infer_compartments covers plain values not matching as typed)
    for compartment in ["Cytoplasm_RadialDistribution", "Cytoplasm"]:
        expected = [x for x in profiles.columns if x.startswith(compartment)]
        assert infer_cp_features(profiles, compartments=compartment) == expected


def test_feature_infer_image():
    features = infer_cp_features(profiles=data_df, image_features=True)
    expected = [
        "Cells_Something_Something",
        "Cytoplasm_Something_Something",
        "Nuclei_Correlation_Manders_AGP_DNA",
        "Nuclei_Correlation_RWC_ER_RNA",
        "Image_Feature_1",
        "Image_Feature_2",
    ]

    assert features == expected


def test_feature_infer_image_ignores_object_columns():
    object_image_df = pd.DataFrame(
        {
            "Image_Feature_1": [1.0, 2.0, 3.0],
            "Image_FileName_DNA": ["a.tif", "b.tif", "c.tif"],
            "Image_FileName_DNA_OMEArrow_ORIG": [{"a": 1}, {"a": 2}, {"a": 3}],
            "Metadata_ImageNumber": [1, 2, 3],
        }
    )

    features = infer_cp_features(profiles=object_image_df, image_features=True)

    assert features == ["Image_Feature_1"]


def test_feature_infer_image_excludes_nested_object_columns_when_enabled():
    object_image_df = pd.DataFrame(
        {
            "Image_Feature_1": [1.0, 2.0, 3.0],
            "Image_Nested_Payload": [{"a": 1}, {"a": 2}, {"a": 3}],
            "Metadata_ImageNumber": [1, 2, 3],
        }
    )

    features = infer_cp_features(profiles=object_image_df, image_features=True)

    assert features == ["Image_Feature_1"]


def test_feature_infer_excludes_nested_object_columns_without_image_prefix():
    object_feature_df = pd.DataFrame(
        {
            "Cells_AreaShape_Area": ["1", "2", "3"],
            "Cells_OMEArrow_Payload": [{"a": 1}, {"a": 2}, {"a": 3}],
            "Metadata_ImageNumber": [1, 2, 3],
        }
    )

    features = infer_cp_features(profiles=object_feature_df)

    assert features == ["Cells_AreaShape_Area"]
