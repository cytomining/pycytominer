import json
import os
import shutil
import tempfile

import numpy as np
import onnx
import pandas as pd
import pytest
from sklearn.preprocessing import RobustScaler, StandardScaler

from pycytominer.cyto_utils.normalize_transform_io import (
    AVAIL_NORM_METHODS,
    OnnxNormalizeTransform,
    load_normalize_transform,
    save_normalize_transform,
)
from pycytominer.operations import InverseNormalTransform, RobustMAD, Spherize

tmpdir = tempfile.gettempdir()

features = ["x", "y", "z", "zz"]

data_df = pd.DataFrame({
    "x": [1, 2, 8, 2, 5, 5, 5, 1],
    "y": [3, 1, 7, 4, 5, 9, 6, 1],
    "z": [1, 8, 2, 5, 6, 22, 2, 2],
    "zz": [14, 46, 1, 6, 30, 100, 2, 2],
}).astype(float)


def _fitted_scaler(method):
    """Build and fit the scaler `normalize()` would build for `method`."""
    if method == "standardize":
        return StandardScaler().fit(data_df)
    if method == "robustize":
        return RobustScaler().fit(data_df)
    if method == "mad_robustize":
        return RobustMAD(epsilon=0.5).fit(data_df)
    if method == "spherize":
        return Spherize(center=True, method="ZCA-cor", epsilon=0.25).fit(data_df)
    if method == "inverse_normal":
        return InverseNormalTransform(n_quantiles=4).fit(data_df)
    raise ValueError(method)


def _metadata(path):
    return {e.key: e.value for e in onnx.load(path).metadata_props}


@pytest.mark.parametrize("method", AVAIL_NORM_METHODS)
def test_save_and_load_roundtrip(method):
    """Saving and loading a fitted scaler should preserve the method, the
    feature order, and the ability to reproduce the original transform()
    output."""
    transform_file = os.path.join(tmpdir, f"test_transform_io_{method}.onnx")
    scaler = _fitted_scaler(method)
    expected = scaler.transform(data_df)

    save_normalize_transform(
        scaler=scaler, method=method, output_file=transform_file, features=features
    )

    assert os.path.exists(transform_file)

    loaded_scaler, loaded_method, loaded_features, params = load_normalize_transform(
        transform_file
    )

    assert loaded_method == method
    assert loaded_features == features
    assert isinstance(params, dict)

    np.testing.assert_allclose(loaded_scaler.transform(data_df), expected)


def test_save_normalize_transform_method_is_lowercased():
    scaler = _fitted_scaler("standardize")
    transform_file = os.path.join(tmpdir, "test_transform_io_uppercase_method.onnx")

    save_normalize_transform(
        scaler=scaler, method="STANDARDIZE", output_file=transform_file
    )

    _, loaded_method, _, _ = load_normalize_transform(transform_file)
    assert loaded_method == "standardize"


def test_save_normalize_transform_invalid_method_raises():
    scaler = _fitted_scaler("standardize")
    transform_file = os.path.join(tmpdir, "test_transform_io_invalid_method.onnx")

    with pytest.raises(ValueError):
        save_normalize_transform(
            scaler=scaler, method="not_a_real_method", output_file=transform_file
        )

    assert not os.path.exists(transform_file)


def test_save_normalize_transform_requires_feature_names_in():
    """A scaler fit on a bare numpy array (no column names) has no
    `feature_names_in_`, and can't be saved since features can't be
    recovered from it on load."""
    scaler = StandardScaler().fit(data_df.to_numpy())
    transform_file = os.path.join(tmpdir, "test_transform_io_no_feature_names.onnx")

    with pytest.raises(ValueError):
        save_normalize_transform(
            scaler=scaler, method="standardize", output_file=transform_file
        )

    assert not os.path.exists(transform_file)


def test_save_normalize_transform_numpy_error_message_is_not_pandas_specific():
    """The error should point at missing column names, not demand pandas."""
    scaler = StandardScaler().fit(data_df.to_numpy())

    with pytest.raises(ValueError, match="named columns"):
        save_normalize_transform(
            scaler=scaler,
            method="standardize",
            output_file=os.path.join(tmpdir, "test_transform_io_numpy_message.onnx"),
        )


@pytest.mark.parametrize(
    ("method", "extra_kwargs", "expected_params"),
    [
        ("standardize", {}, {}),
        ("robustize", {}, {}),
        (
            "mad_robustize",
            {"epsilon": 0.5},
            {"mad_robustize_epsilon": 0.5},
        ),
        (
            "spherize",
            {"center": False, "method": "PCA", "epsilon": 0.25},
            {
                "spherize_center": False,
                "spherize_method": "PCA",
                "spherize_epsilon": 0.25,
            },
        ),
        (
            "inverse_normal",
            {"n_quantiles": 4, "method": "quantile", "random_state": 7},
            {
                "inverse_normal_n_quantiles": 4,
                "inverse_normal_method": "quantile",
                "inverse_normal_ties": "average",
                "inverse_normal_random_state": 7,
            },
        ),
    ],
)
def test_save_normalize_transform_records_method_specific_params(
    method, extra_kwargs, expected_params
):
    """The ONNX file should record method-specific fitting parameters in its
    metadata for provenance/inspection, not just the fitted weights."""
    if method == "standardize":
        scaler = StandardScaler(**extra_kwargs).fit(data_df)
    elif method == "robustize":
        scaler = RobustScaler(**extra_kwargs).fit(data_df)
    elif method == "mad_robustize":
        scaler = RobustMAD(**extra_kwargs).fit(data_df)
    elif method == "spherize":
        scaler = Spherize(**extra_kwargs).fit(data_df)
    elif method == "inverse_normal":
        scaler = InverseNormalTransform(**extra_kwargs).fit(data_df)

    transform_file = os.path.join(tmpdir, f"test_transform_io_params_{method}.onnx")
    save_normalize_transform(
        scaler=scaler, method=method, output_file=transform_file, features=features
    )

    assert json.loads(_metadata(transform_file)["pycytominer_params"]) == (
        expected_params
    )

    _, _, _, loaded_params = load_normalize_transform(transform_file)
    assert loaded_params == expected_params


def test_save_and_load_require_onnx_suffix(tmp_path):
    """Both saving and loading require a ".onnx" path, and nothing is written
    or appended for a path without one."""
    scaler = _fitted_scaler("standardize")
    no_suffix_path = str(tmp_path / "no_suffix")

    with pytest.raises(ValueError, match=r"\.onnx"):
        save_normalize_transform(
            scaler=scaler, method="standardize", output_file=no_suffix_path
        )
    assert not os.path.exists(no_suffix_path)
    assert not os.path.exists(no_suffix_path + ".onnx")

    # A real transform file copied to a path without the suffix is rejected on load
    good = str(tmp_path / "ok.onnx")
    save_normalize_transform(scaler=scaler, method="standardize", output_file=good)
    shutil.copy(good, no_suffix_path)
    with pytest.raises(ValueError, match=r"\.onnx"):
        load_normalize_transform(no_suffix_path)


def test_load_normalize_transform_missing_file_raises():
    missing_path = os.path.join(tmpdir, "does_not_exist_transform.onnx")
    assert not os.path.exists(missing_path)

    with pytest.raises(FileNotFoundError):
        load_normalize_transform(missing_path)


def test_load_normalize_transform_unsupported_method_raises():
    """A file recording a method outside `AVAIL_NORM_METHODS` (e.g. from a
    future/foreign version of the file) should be rejected on load."""
    transform_file = os.path.join(tmpdir, "test_transform_io_bad_method.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )
    model = onnx.load(transform_file)
    for entry in model.metadata_props:
        if entry.key == "pycytominer_method":
            entry.value = json.dumps("not_a_real_method")
    onnx.save(model, transform_file)

    with pytest.raises(ValueError, match="unsupported method"):
        load_normalize_transform(transform_file)


def test_load_normalize_transform_rejects_foreign_onnx_file():
    """An ONNX file lacking pycytominer's metadata should be rejected."""
    transform_file = os.path.join(tmpdir, "test_transform_io_foreign.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )
    model = onnx.load(transform_file)
    del model.metadata_props[:]
    onnx.save(model, transform_file)

    with pytest.raises(ValueError, match="not a pycytominer normalize transform"):
        load_normalize_transform(transform_file)


@pytest.mark.parametrize(
    ("method", "attr_by_param"),
    [
        ("mad_robustize", {"mad_robustize_epsilon": "epsilon"}),
        (
            "spherize",
            {
                "spherize_center": "center",
                "spherize_method": "method",
                "spherize_epsilon": "epsilon",
            },
        ),
        (
            "inverse_normal",
            {
                "inverse_normal_n_quantiles": "n_quantiles",
                "inverse_normal_method": "method",
                "inverse_normal_ties": "ties",
                "inverse_normal_random_state": "random_state",
            },
        ),
    ],
)
def test_stored_params_match_original_scaler_attributes(method, attr_by_param):
    """The recorded params should agree with the fitted scaler that was saved."""
    transform_file = os.path.join(tmpdir, f"test_transform_io_attrs_{method}.onnx")
    scaler = _fitted_scaler(method)
    save_normalize_transform(
        scaler=scaler, method=method, output_file=transform_file, features=features
    )

    _, _, _, params = load_normalize_transform(transform_file)

    assert set(params) == set(attr_by_param)
    for param_name, attr in attr_by_param.items():
        assert params[param_name] == getattr(scaler, attr)


@pytest.mark.parametrize(
    ("inverse_normal_kwargs", "n_rows"),
    [
        ({"method": "blom"}, 8),
        ({"method": "tukey", "ties": "random", "random_state": 3}, 8),
        ({"method": "van_der_waerden"}, 8),
        ({"method": "hazen"}, 8),
        ({"method": "hazen", "ties": "random", "random_state": 3}, 8),
        ({"method": "quantile"}, 8),
        ({"method": "quantile", "n_quantiles": 1000}, 8),
        ({"method": "quantile", "n_quantiles": 4, "random_state": 0}, 8),
    ],
)
def test_inverse_normal_variants_roundtrip(inverse_normal_kwargs, n_rows):
    """Every inverse normal variant (rank-based, random ties, quantile) should
    reproduce its transform() output after a save/load cycle."""
    transform_file = os.path.join(tmpdir, "test_transform_io_inverse_normal_var.onnx")
    scaler = InverseNormalTransform(**inverse_normal_kwargs).fit(data_df)
    save_normalize_transform(
        scaler=scaler,
        method="inverse_normal",
        output_file=transform_file,
        features=features,
    )

    loaded, _, _, _ = load_normalize_transform(transform_file)

    np.testing.assert_allclose(
        loaded.transform(data_df), scaler.transform(data_df), equal_nan=True
    )


def test_inverse_normal_random_state_instance_cannot_be_saved():
    transform_file = os.path.join(tmpdir, "test_transform_io_rs_instance.onnx")
    scaler = InverseNormalTransform(
        method="blom", ties="random", random_state=np.random.RandomState(0)
    ).fit(data_df)

    with pytest.raises(ValueError, match="random_state"):
        save_normalize_transform(
            scaler=scaler,
            method="inverse_normal",
            output_file=transform_file,
            features=features,
        )


def test_loaded_affine_transform_rejects_mismatched_features():
    transform_file = os.path.join(tmpdir, "test_transform_io_mismatch.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )
    loaded, _, _, _ = load_normalize_transform(transform_file)
    assert isinstance(loaded, OnnxNormalizeTransform)

    with pytest.raises(ValueError, match="feature names should match"):
        loaded.transform(data_df.rename(columns={"x": "renamed"}))


def test_loaded_transform_handles_missing_values():
    transform_file = os.path.join(tmpdir, "test_transform_io_nan.onnx")
    scaler = _fitted_scaler("standardize")
    save_normalize_transform(
        scaler=scaler, method="standardize", output_file=transform_file
    )
    loaded, _, _, _ = load_normalize_transform(transform_file)

    with_nan = data_df.copy()
    with_nan.iloc[0, 0] = np.nan
    np.testing.assert_allclose(
        loaded.transform(with_nan), scaler.transform(with_nan), equal_nan=True
    )


def test_save_records_software_versions():
    import platform

    import sklearn

    from pycytominer.__about__ import __version__

    transform_file = os.path.join(tmpdir, "test_transform_io_versions.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )

    assert json.loads(_metadata(transform_file)["pycytominer_versions"]) == {
        "python": platform.python_version(),
        "pandas": pd.__version__,
        "scikit-learn": sklearn.__version__,
        "pycytominer": __version__,
    }
    assert onnx.load(transform_file).producer_version == __version__


def _rewrite_versions(path, versions):
    model = onnx.load(path)
    for entry in model.metadata_props:
        if entry.key == "pycytominer_versions":
            if versions is None:
                model.metadata_props.remove(entry)
            else:
                entry.value = json.dumps(versions)
            break
    onnx.save(model, path)


def test_load_warns_on_version_mismatch():
    transform_file = os.path.join(tmpdir, "test_transform_io_version_mismatch.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )
    versions = json.loads(_metadata(transform_file)["pycytominer_versions"])
    versions["pandas"] = "0.0.1"
    _rewrite_versions(transform_file, versions)

    with pytest.warns(UserWarning, match=r"pandas: saved with 0\.0\.1"):
        loaded, method, _, _ = load_normalize_transform(transform_file)

    # The transform still loads and applies
    assert method == "standardize"
    np.testing.assert_allclose(
        loaded.transform(data_df),
        _fitted_scaler("standardize").transform(data_df),
    )


@pytest.mark.filterwarnings("error")
def test_load_skips_version_check_when_not_recorded():
    transform_file = os.path.join(tmpdir, "test_transform_io_no_versions.onnx")
    save_normalize_transform(
        scaler=_fitted_scaler("standardize"),
        method="standardize",
        output_file=transform_file,
    )
    _rewrite_versions(transform_file, None)

    _, method, _, _ = load_normalize_transform(transform_file)
    assert method == "standardize"


@pytest.mark.parametrize("spherize_method", ["PCA", "PCA-cor", "ZCA", "ZCA-cor"])
def test_spherize_roundtrip_matches_transform(spherize_method):
    """A loaded spherize transform reproduces transform() for every spherize
    method. PCA-based methods name their outputs PC1..PCn; ZCA-based methods
    keep the input feature names."""
    scaler = Spherize(center=True, method=spherize_method, epsilon=0.25).fit(data_df)
    expected = scaler.transform(data_df)
    if spherize_method.startswith("PCA"):
        assert list(expected.columns) == ["PC1", "PC2", "PC3", "PC4"]
    else:
        assert list(expected.columns) == features

    output_file = os.path.join(tmpdir, f"spherize_columns_{spherize_method}.onnx")
    save_normalize_transform(scaler, "spherize", output_file, features=features)
    loaded, _, _, _ = load_normalize_transform(output_file)

    np.testing.assert_allclose(loaded.transform(data_df), expected, atol=1e-6)


@pytest.mark.parametrize("spherize_method", ["PCA", "PCA-cor", "ZCA", "ZCA-cor"])
def test_normalize_spherize_output_columns_survive_roundtrip(tmp_path, spherize_method):
    """normalize() gives the same output column names whether it fits spherize
    or applies a saved spherize transform."""
    from pycytominer import normalize

    profiles = data_df.copy()
    profiles.insert(0, "Metadata_id", range(len(profiles)))
    transform_file = str(tmp_path / "spherize.onnx")
    common = {
        "features": features,
        "meta_features": ["Metadata_id"],
        "method": "spherize",
    }

    fitted = normalize(
        profiles,
        spherize_method=spherize_method,
        transform_output_file=transform_file,
        **common,
    )
    applied = normalize(
        profiles,
        spherize_method=spherize_method,
        fitted_transform_file=transform_file,
        **common,
    )

    expected_columns = (
        ["PC1", "PC2", "PC3", "PC4"] if spherize_method.startswith("PCA") else features
    )
    assert list(fitted.columns) == ["Metadata_id", *expected_columns]
    pd.testing.assert_frame_equal(applied, fitted, atol=1e-6)


@pytest.fixture
def no_onnx(monkeypatch):
    """Make `import onnx` / `import onnxruntime` fail, as without the extra."""
    import sys

    for name in ("onnx", "onnxruntime"):
        monkeypatch.setitem(sys.modules, name, None)


def test_save_and_load_require_onnx_extra(no_onnx, tmp_path):
    """Without the optional onnx extra, save/load fail with install guidance."""
    scaler = _fitted_scaler("standardize")
    path = str(tmp_path / "t.onnx")

    with pytest.raises(ImportError, match=r"pycytominer\[onnx\]"):
        save_normalize_transform(scaler, "standardize", path, features=features)
    with pytest.raises(ImportError, match=r"pycytominer\[onnx\]"):
        load_normalize_transform(path)


@pytest.mark.parametrize("arg", ["transform_output_file", "fitted_transform_file"])
def test_normalize_fails_fast_without_onnx_extra(no_onnx, tmp_path, arg):
    """normalize() raises before fitting when a transform file needs onnx."""
    from pycytominer import normalize

    with pytest.raises(ImportError, match=r"pycytominer\[onnx\]"):
        normalize(
            data_df.copy(),
            features=features,
            meta_features=[],
            **{arg: str(tmp_path / "t.onnx")},
        )


def test_normalize_without_transform_files_does_not_need_onnx(no_onnx):
    """Core normalize() works without the extra when no transform file is used."""
    from pycytominer import normalize

    result = normalize(data_df.copy(), features=features, meta_features=[])
    assert list(result.columns) == features


def test_require_onnx_is_public(no_onnx):
    """require_onnx is exported from cyto_utils for callers that want to
    check for the extra themselves."""
    from pycytominer.cyto_utils import require_onnx

    with pytest.raises(ImportError, match=r"pycytominer\[onnx\]"):
        require_onnx()


def test_save_requires_existing_parent_directory(tmp_path):
    """Saving into a missing directory raises without creating it."""
    missing = tmp_path / "missing_dir"
    with pytest.raises(FileNotFoundError, match="does not exist"):
        save_normalize_transform(
            _fitted_scaler("standardize"),
            "standardize",
            str(missing / "t.onnx"),
        )
    assert not missing.exists()
