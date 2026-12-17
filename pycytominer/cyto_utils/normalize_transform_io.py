"""
Save and load the fitted parameters of a normalize() transform.

Fitted transforms are stored as a single ONNX file (at whatever path the
caller provides, which must end in ".onnx"; no parent-directory requirements
are imposed here). ONNX stores plain data -- a small computation graph plus its weights --
rather than pickled Python objects, so loading a file never executes code. The
versions of the software that wrote a file are recorded, and loading warns if
they differ from the current environment, since results may then not reproduce.
This lets a transform fit on one set of samples (e.g. controls) be reapplied
later to other subsets of data without re-fitting.

The ".onnx" extension (e.g. "controls_standardize.onnx") is required, for both
saving and loading, so that humans and agents encountering the file can tell
what it is and that it should be read back with `load_normalize_transform`.

What is stored, by method:

- "standardize", "robustize", "mad_robustize" and "spherize" are affine, so
  they are written as an ONNX graph (``Sub`` -> ``Div`` -> ``MatMul``, each
  step optional) that is run with ONNX Runtime when the transform is applied.
- "inverse_normal" cannot be expressed with standard ONNX operators (it needs
  the inverse normal CDF and per-feature interpolation, or data-dependent
  ranks), so its fitted values (the quantile landmarks, if any) are stored in
  the file as ordinary tensors next to an identity graph, and pycytominer
  rebuilds the estimator from them on load. This is still data-only: nothing
  in the file is executed. Only ``inverse_normal_method="quantile"`` carries
  fitted state. The rank-based methods ("blom", "tukey", "van_der_waerden",
  "hazen") learn nothing at fit time: a saved file only records their
  settings, and applying it re-ranks whatever data it is given, so the result
  equals normalizing that data directly.

The method, the feature order the transform was fit on, the method-specific
fitting parameters, and the Python, pandas, scikit-learn and pycytominer
versions in use at save time (for provenance) are stored in the model's
``metadata_props`` (onnx.model.metadata_props) so the file is self-documenting (e.g. in a viewer such as
Netron).
"""

import json
import pathlib
import platform
import warnings
from typing import Any, Optional, Union

import numpy as np
import pandas as pd

AVAIL_NORM_METHODS = [
    "standardize",
    "robustize",
    "mad_robustize",
    "spherize",
    "inverse_normal",
]

_METADATA_PREFIX = "pycytominer_"
_PRODUCER_NAME = "pycytominer"
# Smallest ONNX opset providing every operator used here (Sub, Div, MatMul, Identity)
_OPSET_VERSION = 13
# ONNX IR version written to the file. make_model() otherwise stamps the newest
# IR version of the installed `onnx`, which older onnxruntime releases refuse to
# load. IR 8 is the IR version that goes with opset 13, so pinning it keeps files
# loadable across onnx/onnxruntime versions and byte-stable across onnx upgrades.
_IR_VERSION = 8


def require_onnx() -> None:
    """Raise a helpful error if the optional ONNX dependencies are missing.

    Saving and loading normalize transforms needs ``onnx`` and ``onnxruntime``,
    which are an optional extra so core pycytominer stays lightweight.

    Raises
    ------
    ImportError
        If ``onnx`` or ``onnxruntime`` cannot be imported.
    """
    try:
        import onnx  # noqa: F401
        import onnxruntime  # noqa: F401
    except ImportError as exc:
        raise ImportError(
            "Optional dependencies `onnx` and `onnxruntime` are required to save "
            "or load normalize transforms. Please install the `onnx` optional "
            'dependency group: e.g. `pip install "pycytominer[onnx]"`'
        ) from exc


class OnnxNormalizeTransform:
    """A fitted affine normalize() transform backed by an ONNX Runtime session.

    Mimics the small part of the sklearn transformer API that `normalize()`
    relies on: `transform()` and `feature_names_in_`.

    Attributes
    ----------
    feature_names_in_ : numpy.ndarray
        The feature columns (in order) the transform was fit on.
    preserve_float32 : bool
        Whether all-float32 input gives float32 output, as the fitted
        estimator would. True for every affine method except "spherize",
        whose fitted estimator returns float64.
    """

    def __init__(
        self,
        model_bytes: bytes,
        feature_names: list[str],
        preserve_float32: bool = True,
    ) -> None:
        """Initialize the transform from a serialized ONNX model.

        Parameters
        ----------
        model_bytes : bytes
            The serialized ONNX model as a byte string.
        feature_names : list[str]
            The names of the input features, in the order they were fit on.
        preserve_float32 : bool, default True
            Whether to return float32 when every input column is float32.

        Raises
        ------
        ValueError
            If the number of input features in the ONNX model does not match the
            number of feature names provided, or the number of outputs does not
            match the number of column names.
        """
        import onnxruntime as ort

        self._session = ort.InferenceSession(
            model_bytes, providers=["CPUExecutionProvider"]
        )
        self._input_name = self._session.get_inputs()[0].name
        n_inputs = self._session.get_inputs()[0].shape[-1]
        if isinstance(n_inputs, int) and n_inputs != len(feature_names):
            raise ValueError(
                f"the graph takes {n_inputs} inputs but {len(feature_names)} "
                "features are recorded"
            )
        self.feature_names_in_ = np.asarray(feature_names, dtype=object)
        self.n_features_in_ = len(feature_names)
        self.preserve_float32 = preserve_float32

    def transform(self, X: pd.DataFrame) -> np.ndarray:
        """Apply the transform.

        Parameters
        ----------
        X : pd.DataFrame
            Profiles with the same columns, in the same order, as at fit time.

        Returns
        -------
        numpy.ndarray
            The transformed values.

        Raises
        ------
        ValueError
            If the columns of `X` do not match the feature names (and order)
            the transform was fit on.
        """
        incoming = np.asarray(X.columns, dtype=object)
        if not np.array_equal(incoming, self.feature_names_in_):
            raise ValueError(
                "The feature names should match those that were passed during fit. "
                f"Features seen at fit time: {list(self.feature_names_in_)}. "
                f"Features seen now: {list(incoming)}."
            )
        # The graph's input is declared as float64 (TensorProto.DOUBLE) and
        # ONNX Runtime rejects any other dtype, so cast here. Every value
        # normalize() accepts (ints, bools, nullable ints with pd.NA, float32)
        # converts exactly or to the nearest double, with pd.NA becoming NaN;
        # non-numeric values raise a ValueError.
        values = X.to_numpy(dtype=np.float64, na_value=np.nan)
        result = self._session.run(None, {self._input_name: values})[0]
        # The fitted estimators keep float32 when every input column is
        # float32, so match that rather than always returning float64.
        if (
            self.preserve_float32
            and len(X.columns)
            and all(dtype == np.float32 for dtype in X.dtypes)
        ):
            result = result.astype(np.float32)
        return result


def _affine_parts(scaler: Any, method: str) -> dict[str, Any]:
    """Pull the (offset, divisor, projection) arrays off a fitted affine scaler.

    Every affine method computes ``((X - offset) / divisor) @ projection`` where
    any of the three may be absent.

    Parameters
    ----------
    scaler : Any
        The fitted scaler object.
    method : str
        The name of the normalization method.

    Returns
    -------
    dict[str, Any]
        A dictionary containing the offset, divisor, and projection arrays.
    """
    if method in ("standardize", "robustize"):
        center, scale = (
            (scaler.mean_, scaler.scale_)
            if method == "standardize"
            else (scaler.center_, scaler.scale_)
        )
        return {"offset": center, "divisor": scale, "projection": None}
    if method == "mad_robustize":
        return {
            "offset": scaler.median.to_numpy(),
            "divisor": (scaler.mad + scaler.epsilon).to_numpy(),
            "projection": None,
        }
    # spherize
    if scaler.method in ("PCA-cor", "ZCA-cor"):
        offset, divisor = scaler.standard_scaler.mean_, scaler.standard_scaler.scale_
    elif scaler.center:
        offset, divisor = scaler.mean_centerer.mean_, None
    else:
        offset, divisor = None, None
    return {"offset": offset, "divisor": divisor, "projection": scaler.W}


def _build_affine_graph(parts: dict[str, Any], n_features: int, n_outputs: int):
    """Build the ONNX graph for ``((X - offset) / divisor) @ projection``.

    Steps whose array is None are omitted; if all are absent the graph is a
    single identity node.

    Parameters
    ----------
    parts : dict[str, Any]
        The offset, divisor, and projection arrays, as returned by
        `_affine_parts`. Any of them may be None.
    n_features : int
        The number of input features.
    n_outputs : int
        The number of output columns.

    Returns
    -------
    onnx.GraphProto
        The ONNX graph computing the affine transform.
    """
    from onnx import TensorProto, helper, numpy_helper

    nodes, initializers = [], []
    current = "X"
    for step, op, key in (
        ("center", "Sub", "offset"),
        ("scale", "Div", "divisor"),
        ("project", "MatMul", "projection"),
    ):
        array = parts[key]
        if array is None:
            continue
        initializers.append(
            numpy_helper.from_array(np.asarray(array, dtype=np.float64), name=key)
        )
        nodes.append(helper.make_node(op, [current, key], [step], name=step))
        current = step
    if not nodes:
        nodes.append(helper.make_node("Identity", ["X"], ["Y"], name="identity"))
    else:
        nodes[-1].output[0] = "Y"

    return helper.make_graph(
        nodes,
        "pycytominer_normalize",
        [helper.make_tensor_value_info("X", TensorProto.DOUBLE, [None, n_features])],
        [helper.make_tensor_value_info("Y", TensorProto.DOUBLE, [None, n_outputs])],
        initializer=initializers,
    )


def _build_inverse_normal_graph(scaler: Any, n_features: int):
    """Store an inverse normal transform's fitted values next to an identity graph.

    The graph itself does not compute the transform (see the module docstring);
    the tensors are read back by `load_normalize_transform`.

    Parameters
    ----------
    scaler : Any
        The fitted InverseNormalTransform object.
    n_features : int
        The number of input features.

    Returns
    -------
    onnx.GraphProto
        An identity graph carrying the quantile landmarks (if any) as
        initializer tensors.
    """
    from onnx import TensorProto, helper, numpy_helper

    initializers = []
    if scaler.method == "quantile":
        quantiles = scaler.transformer_
        initializers = [
            numpy_helper.from_array(
                np.asarray(quantiles.quantiles_, dtype=np.float64), name="quantiles"
            ),
            numpy_helper.from_array(
                np.asarray(quantiles.references_, dtype=np.float64), name="references"
            ),
        ]
    return helper.make_graph(
        [helper.make_node("Identity", ["X"], ["Y"], name="identity")],
        "pycytominer_normalize_inverse_normal",
        [helper.make_tensor_value_info("X", TensorProto.DOUBLE, [None, n_features])],
        [helper.make_tensor_value_info("Y", TensorProto.DOUBLE, [None, n_features])],
        initializer=initializers,
        doc_string=(
            "This identity graph does not compute the inverse normal transform, "
            "which has no standard ONNX operators. pycytominer applies it from "
            "the stored tensors and metadata (see load_normalize_transform)."
        ),
    )


def _extract_normalize_scaler_params(scaler: Any, method: str) -> dict[str, Any]:
    """Pull the method-specific fitting parameters off a fitted scaler.

    These are already embedded in the graph itself (as weights), so they aren't
    needed to reapply the transform. They're recorded as their own metadata
    entry so the file is self-documenting (a user can see which parameters a
    saved transform was fit with without loading it), and so `normalize` can
    warn when a caller passes conflicting values alongside a saved transform.

    Parameters
    ----------
    scaler : Any
        The fitted scaler object.
    method : str
        The name of the normalization method.

    Returns
    -------
    dict[str, Any]
        The method-specific fitting parameters (empty for methods with none).
    """
    if method == "mad_robustize":
        return {"mad_robustize_epsilon": scaler.epsilon}
    if method == "spherize":
        return {
            "spherize_center": scaler.center,
            "spherize_method": scaler.method,
            "spherize_epsilon": scaler.epsilon,
        }
    if method == "inverse_normal":
        return {
            "inverse_normal_n_quantiles": scaler.n_quantiles,
            "inverse_normal_method": scaler.method,
            "inverse_normal_ties": scaler.ties,
            # np.integer is not JSON serializable; other invalid types are
            # rejected with a clear error by _inverse_normal_config
            "inverse_normal_random_state": (
                int(scaler.random_state)
                if isinstance(scaler.random_state, np.integer)
                else scaler.random_state
            ),
        }
    return {}


def _inverse_normal_config(scaler: Any) -> dict[str, Any]:
    """Get the constructor arguments needed to rebuild an InverseNormalTransform.

    Parameters
    ----------
    scaler : Any
        The fitted InverseNormalTransform object.

    Returns
    -------
    dict[str, Any]
        The constructor arguments, plus the fitted ``n_quantiles_`` when the
        method is "quantile".

    Raises
    ------
    ValueError
        If the scaler's `random_state` is not an int or None.
    """
    random_state = scaler.random_state
    if random_state is not None and not isinstance(random_state, (int, np.integer)):
        raise ValueError(
            "inverse_normal_random_state must be an int or None to be saved, "
            f"not {type(random_state).__name__}."
        )
    config = {
        "n_quantiles": int(scaler.n_quantiles),
        "random_state": None if random_state is None else int(random_state),
        "method": scaler.method,
        "ties": scaler.ties,
    }
    if scaler.method == "quantile":
        config["n_quantiles_"] = int(scaler.n_quantiles_)
    return config


def _software_versions() -> dict[str, str]:
    """Get the versions of the software used to write a transform.

    These are recorded for provenance and reproducibility only.

    Returns
    -------
    dict[str, str]
        A mapping of package name to version for Python, pandas,
        scikit-learn, and pycytominer.
    """
    import sklearn

    from pycytominer.__about__ import __version__

    return {
        "python": platform.python_version(),
        "pandas": pd.__version__,
        "scikit-learn": sklearn.__version__,
        "pycytominer": __version__,
    }


def _check_software_versions(input_path: pathlib.Path, saved: Any) -> None:
    """Warn if the versions recorded at save time differ from this environment.

    Files without a versions entry (e.g. written before it was recorded) are not
    checked.

    Parameters
    ----------
    input_path : pathlib.Path
        The path of the file being loaded, used in error messages.
    saved : Any
        The versions mapping recorded in the file, or None if absent.

    Raises
    ------
    ValueError
        If `saved` is not a mapping.

    Warns
    -----
    UserWarning
        If any recorded version differs from the current environment.
    """
    if saved is None:
        return
    current = _software_versions()
    if not isinstance(saved, dict):
        raise ValueError(
            f"'{input_path}' is not a valid pycytominer normalize transform: its "
            "versions metadata must be a mapping of package name to version."
        )
    mismatched = {
        name: (saved.get(name), current_version)
        for name, current_version in current.items()
        if saved.get(name) != current_version
    }
    if mismatched:
        details = "; ".join(
            f"{name}: saved with {was}, current {now}"
            for name, (was, now) in mismatched.items()
        )
        warnings.warn(
            f"'{input_path}' was saved in a different software environment ({details}). "
            "Results may differ from those in the original environment; recreate "
            "that environment if you need them to reproduce exactly.",
            UserWarning,
            stacklevel=3,
        )


def check_transform_output_file(
    output_file: Union[str, pathlib.Path], overwrite: bool = False
) -> None:
    """Check that a transform can be written to `output_file`.

    `normalize` calls this before fitting, so a bad path fails fast instead of
    after the fit.

    Parameters
    ----------
    output_file : str or pathlib.Path
        Where the transform will be written.
    overwrite : bool, default False
        Whether an existing file at `output_file` may be replaced.

    Raises
    ------
    ValueError
        If `output_file` does not end in ".onnx".
    FileNotFoundError
        If the parent directory of `output_file` does not exist. Pycytominer
        does not create missing directories.
    FileExistsError
        If `output_file` already exists and `overwrite` is False.
    """
    output_path = pathlib.Path(output_file)
    if output_path.suffix != ".onnx":
        raise ValueError(
            f"Expected an ONNX file (with .onnx extension), but got '{output_file}'."
        )
    if not output_path.parent.is_dir():
        raise FileNotFoundError(
            f"The directory for '{output_file}' does not exist. Create it first: "
            "pycytominer does not create missing directories."
        )
    if output_path.exists() and not overwrite:
        raise FileExistsError(
            f"'{output_file}' already exists. Choose another path, or pass "
            "overwrite=True (overwrite_transform=True in normalize) to replace it."
        )


def _check_features_match_scaler(scaler: Any, features: list[str]) -> None:
    """Raise if `features` disagree with what `scaler` was fit on.

    The saved feature list labels the columns of the transform, which applies
    positionally, so a mismatch would silently mislabel every output column.

    Parameters
    ----------
    scaler : Any
        The fitted scaler.
    features : list[str]
        The feature names to record, in order.

    Raises
    ------
    ValueError
        If the scaler recorded feature names and `features` differs from them
        in names or order, or if the number of features differs from the
        number the scaler was fit on.
    """
    fitted_names = getattr(scaler, "feature_names_in_", None)
    if fitted_names is not None:
        fitted_names = [str(name) for name in fitted_names]
        if features != fitted_names:
            raise ValueError(
                "`features` must match the feature names, in order, that the "
                f"scaler was fit on. Scaler: {fitted_names}. Given: {features}."
            )
    n_fitted = getattr(scaler, "n_features_in_", None)
    if n_fitted is not None and len(features) != n_fitted:
        raise ValueError(
            f"The scaler was fit on {n_fitted} features, but {len(features)} "
            "feature names were given."
        )


def save_normalize_transform(
    scaler: Any,
    method: str,
    output_file: Union[str, pathlib.Path],
    features: Optional[list[str]] = None,
    overwrite: bool = False,
) -> Union[str, pathlib.Path]:
    """Save the fitted parameters of a normalize() scaler to disk as ONNX.

    Parameters
    ----------
    scaler : Any
        The fitted StandardScaler, RobustScaler, RobustMAD, Spherize, or
        InverseNormalTransform instance produced by the fitting step of
        `pycytominer.normalize`. Must have been fit on a pandas DataFrame,
        so that it carries a `feature_names_in_` attribute.
    method : str
        The normalization method used to fit `scaler`. One of "standardize",
        "robustize", "mad_robustize", "spherize", "inverse_normal".
    output_file : str or pathlib.Path
        Where to write the transform. Must end in ".onnx", e.g.
        "controls_standardize.onnx". Pycytominer does not create any missing
        parent directories.
    features : list[str] or None, default None
        The feature columns (in order) `scaler` was fit on. If None, they are
        read from `scaler.feature_names_in_`, which only scikit-learn scalers
        fit on a DataFrame provide; the other scalers require this argument.
        If the scaler recorded feature names, `features` must equal them,
        in the same order.
    overwrite : bool, default False
        Whether an existing file at `output_file` may be replaced.

    Returns
    -------
    str or pathlib.Path
        The `output_file` path that was written.

    Raises
    ------
    FileNotFoundError
        If the parent directory of `output_file` does not exist.
    FileExistsError
        If `output_file` already exists and `overwrite` is False.
    ValueError
        If `output_file` does not end in ".onnx", if `method` is not a
        supported method, if `features` disagrees with the names or number
        of features the scaler was fit on, if the feature names are
        unavailable (`features` is None and `scaler` has no
        `feature_names_in_` attribute), or if
        an inverse normal transform's `random_state` is not an int or None.

    Examples
    --------
    >>> save_normalize_transform(
    ...     scaler, "standardize", "controls_standardize.onnx"
    ... )  # doctest: +SKIP
    """
    require_onnx()
    import onnx
    from onnx import helper

    check_transform_output_file(output_file, overwrite=overwrite)

    method = method.lower()
    if method not in AVAIL_NORM_METHODS:
        raise ValueError(f"method '{method}' must be one of {AVAIL_NORM_METHODS}")

    if features is None:
        if not hasattr(scaler, "feature_names_in_"):
            raise ValueError(
                "scaler must be fit on a DataFrame with named columns (not a bare "
                "array) so its feature names (scaler.feature_names_in_) are "
                "recorded before saving, or the features must be passed "
                "explicitly."
            )
        features = list(scaler.feature_names_in_)

    # feature_names_in_ is an object array that may hold non-str labels (ints,
    # np.str_); the names go into ONNX metadata as JSON, so they must be plain str.
    features = [str(name) for name in features]
    _check_features_match_scaler(scaler, features)
    n_features = len(features)
    model_metadata: dict[str, Any] = {
        "method": method,
        "features": features,
        "params": _extract_normalize_scaler_params(scaler, method),
        "versions": _software_versions(),
    }

    if method == "inverse_normal":
        model_metadata["config"] = _inverse_normal_config(scaler)
        graph = _build_inverse_normal_graph(scaler, n_features)
    else:
        parts = _affine_parts(scaler, method)
        n_outputs = (
            n_features if parts["projection"] is None else parts["projection"].shape[1]
        )
        graph = _build_affine_graph(parts, n_features, n_outputs)

    model = helper.make_model(
        graph,
        producer_name=_PRODUCER_NAME,
        producer_version=model_metadata["versions"]["pycytominer"],
        opset_imports=[helper.make_opsetid("", _OPSET_VERSION)],
    )
    model.ir_version = _IR_VERSION
    for key, value in model_metadata.items():
        entry = model.metadata_props.add()
        entry.key = _METADATA_PREFIX + key
        entry.value = json.dumps(value)
    onnx.checker.check_model(model)

    with open(output_file, "wb") as handle:
        handle.write(model.SerializeToString())
    return output_file


def _load_inverse_normal(
    model: Any, model_metadata: dict[str, Any], features: list[str]
) -> Any:
    """Rebuild a fitted InverseNormalTransform from tensors and config.

    Parameters
    ----------
    model : Any
        The loaded ONNX model holding the stored quantile tensors.
    model_metadata : dict[str, Any]
        The decoded model metadata, including the ``config`` entry.
    features : list[str]
        The feature names, in the order the transform was fit on.

    Returns
    -------
    Any
        The InverseNormalTransform with its fitted state restored.
    """
    from onnx import numpy_helper
    from sklearn.preprocessing import QuantileTransformer

    from pycytominer.operations.transform import InverseNormalTransform

    config = dict(model_metadata["config"])
    n_quantiles_ = config.pop("n_quantiles_", None)
    scaler = InverseNormalTransform(**config)
    scaler.feature_names_in_ = np.asarray(features, dtype=object)
    scaler.n_features_in_ = len(features)

    if scaler.method == "quantile":
        tensors = {t.name: numpy_helper.to_array(t) for t in model.graph.initializer}
        scaler.n_quantiles_ = n_quantiles_
        transformer = QuantileTransformer(
            n_quantiles=n_quantiles_,
            output_distribution="normal",
            random_state=scaler.random_state,
        )
        transformer.quantiles_ = tensors["quantiles"]
        transformer.references_ = tensors["references"]
        transformer.n_features_in_ = len(features)
        transformer.feature_names_in_ = scaler.feature_names_in_
        scaler.transformer_ = transformer
    return scaler


def load_normalize_transform(
    input_file: Union[str, pathlib.Path],
) -> tuple[Any, str, list[str], dict[str, Any]]:
    """Load a previously-saved normalize() transform from disk.

    Parameters
    ----------
    input_file : str or pathlib.Path
        Path to the saved transform, exactly as passed to
        `save_normalize_transform`. Must end in ".onnx".

    Returns
    -------
    scaler : Any
        An object with its fitted state restored, ready to call `.transform()`
        on a DataFrame with the saved features. For the affine methods this is
        an `OnnxNormalizeTransform` executed by ONNX Runtime; for
        "inverse_normal" it is a rebuilt `InverseNormalTransform`.
    method : str
        The normalization method the scaler was fit with.
    features : list[str]
        The feature columns (in order) the scaler expects as input.
    params : dict[str, Any]
        The method-specific fitting parameters recorded for provenance (see
        `_extract_normalize_scaler_params`). Not required to reapply the transform.

    Raises
    ------
    FileNotFoundError
        If `input_file` does not exist.
    ValueError
        If the file cannot be parsed as ONNX, is not a pycytominer normalize
        transform, records a method outside `AVAIL_NORM_METHODS`, carries a
        or carries a malformed payload (bad features, missing tensors or
        columns).

    Warns
    -----
    UserWarning
        If the file was saved with different Python, pandas, scikit-learn or
        pycytominer versions than the current environment.

    Examples
    --------
    >>> scaler, method, features, params = load_normalize_transform(
    ...     "controls_standardize.onnx"
    ... )  # doctest: +SKIP
    """
    require_onnx()
    import onnx

    input_path = pathlib.Path(input_file)

    if not input_path.exists():
        raise FileNotFoundError(
            f"Could not find '{input_path}', as written by save_normalize_transform()."
        )

    if input_path.suffix != ".onnx":
        raise ValueError(
            f"Expected an ONNX file (with .onnx extension), but got '{input_path}'."
        )

    not_a_transform = f"'{input_path}' is not a valid pycytominer normalize transform"

    try:
        model = onnx.load(str(input_path))
        onnx.checker.check_model(model)
        model_metadata = {
            entry.key[len(_METADATA_PREFIX) :]: json.loads(entry.value)
            for entry in model.metadata_props
            if entry.key.startswith(_METADATA_PREFIX)
        }
    except Exception as exc:
        raise ValueError(f"{not_a_transform}: it could not be parsed ({exc}).") from exc

    if "method" not in model_metadata or "features" not in model_metadata:
        raise ValueError(
            f"'{input_path}' is not a pycytominer normalize transform: its "
            f"'{_METADATA_PREFIX}method'/'{_METADATA_PREFIX}features' metadata "
            "is missing."
        )

    _check_software_versions(input_path, model_metadata.get("versions"))

    method = model_metadata["method"]
    if method not in AVAIL_NORM_METHODS:
        raise ValueError(f"Cannot load transform for unsupported method '{method}'")

    features = model_metadata["features"]
    if (
        not isinstance(features, list)
        or not features
        or not all(isinstance(f, str) for f in features)
    ):
        raise ValueError(
            f"{not_a_transform}: its features metadata must be a non-empty list "
            "of strings."
        )
    params = model_metadata.get("params", {})

    try:
        if method == "inverse_normal":
            scaler = _load_inverse_normal(model, model_metadata, features)
        else:
            scaler = OnnxNormalizeTransform(
                model.SerializeToString(),
                features,
                preserve_float32=method != "spherize",
            )
    except Exception as exc:
        raise ValueError(
            f"{not_a_transform}: its '{method}' payload is incomplete or "
            f"inconsistent ({type(exc).__name__}: {exc})."
        ) from exc

    return scaler, method, features, params
