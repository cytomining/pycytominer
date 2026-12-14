"""
Class to interact with single cell morphological profiles.
"""

import warnings
from typing import Optional, Union, cast

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

from pycytominer import annotate, normalize
from pycytominer.aggregate import aggregate
from pycytominer.cyto_utils import (
    aggregate_fields_count,
    aggregate_image_features,
    assert_linking_cols_complete,
    check_aggregate_operation,
    check_compartments,
    check_fields_of_view,
    check_fields_of_view_format,
    extract_image_features,
    get_default_compartments,
    get_default_linking_cols,
    infer_cp_features,
    output,
    provide_linking_cols_feature_name_update,
)
from pycytominer.cyto_utils.output import check_gz_compression

default_compartments = get_default_compartments()
default_linking_cols = get_default_linking_cols()


class SingleCells:
    """This is a class to interact with single cell morphological profiles. Interaction
    includes aggregation, normalization, and output.

    .. warning::
        The ``SingleCells`` class is deprecated and will be removed in a
        future Pycytominer release. Please use
        `CytoTable <https://github.com/cytomining/CytoTable>`_ instead.

    Attributes
    ----------
    sql_file : str
        SQLite connection pointing to the single cell database.
        The string prefix must be "sqlite:///".
    strata : list of str, default ["Metadata_Plate", "Metadata_Well"]
        The columns to groupby and aggregate single cells.
    aggregation_operation : str, default "median"
        Operation to perform single cell aggregation.
    output_file : str, default None
        If specified, the location to write the file.
    compartments : list of str, default ["cells", "cytoplasm", "nuclei"]
        list of compartments to process.
    compartment_linking_cols : dict, default noted below
        Dictionary identifying how to merge columns across tables.
    merge_cols : list of str, default ["TableNumber", "ImageNumber"]
        Columns indicating how to merge image and compartment data.
    image_cols : list of str, default ["TableNumber", "ImageNumber", "Metadata_Site"]
        Columns to select from the image table.
    add_image_features: bool, default False
        Whether to add image features to the profiles.
    image_feature_categories : list of str, optional
        list of categories of features from the image table to add to the profiles.
    features: str or list of str, default "infer"
        list of features that should be loaded or aggregated.
    load_image_data : bool, default True
        Whether or not the image data should be loaded into memory.
    image_table_name : str, default "image"
        The name of the table inside the SQLite file of image measurements.
    subsample_frac : float, default 1
        The percentage of single cells to select (0 < subsample_frac <= 1).
    subsample_n : str or int, default "all"
        How many samples to subsample - do not specify both subsample_frac and subsample_n.
    subsampling_random_state : str or int, default None
        The random state to init subsample.
    fields_of_view : list of int, str, default "all"
        list of fields of view to aggregate.
    fields_of_view_feature : str, default "Metadata_Site"
        Name of the fields of view feature.
    object_feature : str, default "Metadata_ObjectNumber"
        Object number feature.
    default_datatype_float: type
        Numpy floating point datatype to use for load_compartment and resulting
        dataframes. This parameter may be used to assist with performance-related
        issues by reducing the memory required for floating-point data.
        For example, using np.float32 instead of np.float64 for this parameter
        will reduce memory consumed by float columns by roughly 50%.
        Please note: using any besides np.float64 are experimentally
        unverified.

    Notes
    -----
    .. note::
        The argument ``compartment_linking_cols`` is designed to work with CellProfiler
        output, as curated by cytominer-database. The default is:

        .. code-block:: python

            {
                "cytoplasm": {
                    "cells": "Cytoplasm_Parent_Cells",
                    "nuclei": "Cytoplasm_Parent_Nuclei",
                },
                "cells": {"cytoplasm": "ObjectNumber"},
                "nuclei": {"cytoplasm": "ObjectNumber"},
            }
    """

    def __init__(
        self,
        sql_file: str,
        strata: list[str] = ["Metadata_Plate", "Metadata_Well"],
        aggregation_operation: str = "median",
        output_file: Optional[str] = None,
        compartments: list[str] = default_compartments,
        compartment_linking_cols: dict[str, dict[str, str]] = default_linking_cols,
        merge_cols: list[str] = ["TableNumber", "ImageNumber"],
        image_cols: list[str] = ["TableNumber", "ImageNumber", "Metadata_Site"],
        add_image_features: bool = False,
        image_feature_categories: Optional[list[str]] = None,
        features: Union[str, list[str]] = "infer",
        load_image_data: bool = True,
        image_table_name: str = "image",
        subsample_frac: float = 1.0,
        subsample_n: Union[str, int] = "all",
        subsampling_random_state: Optional[Union[str, int]] = None,
        fields_of_view: Union[str, list[Union[int]]] = "all",
        fields_of_view_feature: str = "Metadata_Site",
        object_feature: str = "Metadata_ObjectNumber",
        default_datatype_float: type[np.generic] = np.float64,
    ):
        """Constructor method"""
        # Check compartments specified
        check_compartments(compartments)

        # Check if correct operation is specified
        aggregation_operation = check_aggregate_operation(aggregation_operation)

        # Check that the subsample_frac is between 0 and 1
        if not subsample_frac > 0 and subsample_frac <= 1:
            raise ValueError("subsample_frac must be between 0 and 1")

        # set SingleCells deprecation warning and recommend CytoTable
        warnings.warn(
            "The SingleCells class is deprecated and will be removed in a future "
            "Pycytominer release. Please use CytoTable instead: "
            "https://github.com/cytomining/CytoTable",
            category=DeprecationWarning,
            stacklevel=2,
        )

        self.sql_file = sql_file
        self.strata = strata
        self.load_image_data = load_image_data
        self.image_table_name = image_table_name
        self.aggregation_operation = aggregation_operation.lower()
        self.output_file = output_file
        self.merge_cols = merge_cols
        self.image_cols = image_cols
        self.add_image_features = add_image_features
        self.image_feature_categories = image_feature_categories
        self.features = features
        self.subsample_frac = subsample_frac
        self.subsample_n = subsample_n
        self.subset_data_df: Optional[pd.DataFrame] = None
        self.subsampling_random_state = subsampling_random_state
        self.is_aggregated = False
        self.is_subset_computed = False
        self.compartments = compartments
        self.compartment_linking_cols = compartment_linking_cols
        self.fields_of_view_feature = fields_of_view_feature
        self.object_feature = object_feature
        self.default_datatype_float = default_datatype_float

        # Confirm that the compartments and linking cols are formatted properly
        assert_linking_cols_complete(
            compartments=self.compartments, linking_cols=self.compartment_linking_cols
        )

        # Build a dictionary to update linking column feature names
        self.linking_col_rename = provide_linking_cols_feature_name_update(
            self.compartment_linking_cols
        )

        if self.subsample_n != "all":
            self.set_subsample_n(self.subsample_n)

        # Connect to sqlite engine
        self.engine = create_engine(self.sql_file)
        self.conn = self.engine.connect()

        # Throw an error if both subsample_frac and subsample_n is set
        self._check_subsampling()

        # Confirm that the input fields of view is valid
        self.fields_of_view = check_fields_of_view_format(fields_of_view)

        # attribute to track image table data load status
        self.image_data_loaded = False
        if self.load_image_data:
            self.load_image(image_table_name=self.image_table_name)

    def _check_subsampling(self):
        """Internal method checking if subsampling options were specified correctly.

        Returns
        -------
        None
            Nothing is returned.
        """

        # Check that the user didn't specify both subset frac and subsample all
        if not (self.subsample_frac == 1 or self.subsample_n == "all"):
            raise ValueError("Do not set both subsample_frac and subsample_n")

    def set_output_file(self, output_file: str):
        """Setting operation to conveniently rename output file.

        Parameters
        ----------
        output_file : str
            New output file name.

        Returns
        -------
        None
            Nothing is returned.
        """

        self.output_file = output_file

    def set_subsample_frac(self, subsample_frac: float):
        """Setting operation to conveniently update the subsample fraction.

        Parameters
        ----------
        subsample_frac : float, default 1
            Percentage of single cells to select (0 < subsample_frac <= 1).

        Returns
        -------
        None
            Nothing is returned.
        """

        self.subsample_frac = subsample_frac
        self._check_subsampling()

    def set_subsample_n(self, subsample_n: Union[str, int]):
        """Setting operation to conveniently update the subsample n.

        Parameters
        ----------
        subsample_n : int, default "all"
            Indicate how many sample to subsample - do not specify both subsample_frac and subsample_n.

        Returns
        -------
        None
            Nothing is returned.
        """

        try:
            self.subsample_n = int(subsample_n)
        except ValueError:
            raise ValueError("subsample n must be an integer or coercable")
        self._check_subsampling()

    def set_subsample_random_state(self, random_state: int):
        """Setting operation to conveniently update the subsample random state.

        Parameters
        ----------
        random_state: int, optional
            The random state to init subsample.

        Returns
        -------
        None
            Nothing is returned.
        """

        self.subsampling_random_state = random_state

    def load_image(self, image_table_name: Optional[str] = None):
        """Load image table from sqlite file

        Returns
        -------
        None
            Nothing is returned.
        """
        if image_table_name is None:
            image_table_name = self.image_table_name

        image_query = f"select * from {image_table_name}"
        self.image_df = pd.read_sql(sql=image_query, con=self.conn)

        if self.add_image_features:
            if self.image_feature_categories is None:
                raise ValueError(
                    "If add_image_features is True, image_feature_categories must be specified"
                )

            self.image_features_df = extract_image_features(
                self.image_feature_categories,
                self.image_df,
                self.image_cols,
                self.strata,
            )

        image_features = list(np.union1d(self.image_cols, self.strata))
        self.image_df = self.image_df[image_features]

        if self.fields_of_view != "all":
            if not isinstance(self.fields_of_view, list):
                raise ValueError("fields_of_view must be a list of integers or 'all'")

            check_fields_of_view(
                list(np.unique(self.image_df[self.fields_of_view_feature])),
                list(self.fields_of_view),
            )
            self.image_df = self.image_df.query(
                f"{self.fields_of_view_feature}==@self.fields_of_view"
            )

            if self.add_image_features:
                self.image_features_df = self.image_features_df.query(
                    f"{self.fields_of_view_feature}==@self.fields_of_view"
                )

        self.image_data_loaded = True

    def count_cells(
        self,
        compartment: str = "cells",
        merge_cols: list[str] = ["TableNumber", "ImageNumber"],
        object_col: str = "ObjectNumber",
        image_count_col: str = "Count_Cells",
        count_subset: bool = False,
    ) -> pd.DataFrame:
        """Determine how many cells are measured per well.

        Parameters
        ----------
        compartment : str, default "cells"
            Compartment to subset.
        merge_cols : list[str], default ["TableNumber", "ImageNumber"]
            Columns used to merge image and compartment tables when falling back
            to object-level counting. Must include at least one column when
            image_count_col is unavailable.
        object_col : str, default "ObjectNumber"
            Column used as the object identifier when falling back to
            object-level counting. Must be non-empty when image_count_col is
            unavailable.
        image_count_col : str, default "Count_Cells"
            Image-level count column to sum by strata before falling back to
            object-level counting.
        count_subset : bool, default False
            Whether or not count the number of cells as specified by the strata groups.

        Returns
        -------
        pd.DataFrame
            DataFrame of cell counts in the experiment.
        """

        check_compartments([compartment])

        # count the number of cells per group by merging image and compartment data
        # if count_subset is True, otherwise use image-level count or object counting
        # without merging
        if count_subset:
            if not self.is_aggregated:
                raise RuntimeError("Make sure to aggregate_profiles() first!")

            if not self.is_subset_computed:
                raise RuntimeError("Make sure to get_subsample() first!")

            # Guard so mypy knows they're non-None at runtime
            if self.subset_data_df is None:
                raise RuntimeError("count_cells() did not set subset_data_df")

            count_df = (
                self.subset_data_df
                .groupby(self.strata)[self.object_feature]
                .count()
                .reset_index()
                .rename({self.object_feature: "cell_count"}, axis="columns")
            )
        else:
            # prefer image-level count feature when available, then fallback to object
            # counting.
            if image_count_col in self.image_df.columns:
                count_df = (
                    self.image_df
                    .groupby(self.strata)[image_count_col]
                    .sum()
                    .reset_index()
                    .rename({image_count_col: "cell_count"}, axis="columns")
                )
                return count_df

            # if the image-level count column is present in the image table, use it to
            # compute cell counts per strata.
            image_table_col_names = self.get_sql_table_col_names(self.image_table_name)
            if image_count_col in image_table_col_names:
                image_count_query_cols = ", ".join([*self.merge_cols, image_count_col])
                image_count_query = (
                    f"select {image_count_query_cols} from {self.image_table_name}"
                )
                image_count_df = pd.read_sql(sql=image_count_query, con=self.conn)
                count_df = self.image_df.merge(
                    image_count_df, how="inner", on=self.merge_cols
                )
                count_df = (
                    count_df
                    .groupby(self.strata)[image_count_col]
                    .sum()
                    .reset_index()
                    .rename({image_count_col: "cell_count"}, axis="columns")
                )
                return count_df

            # Fall back to object-level counting when an image-level count column
            # is unavailable in both the loaded image data and the SQL image table.
            # This path requires merge columns to attach image metadata to object
            # rows before grouping by strata.
            if len(merge_cols) < 1:
                raise ValueError("merge_cols must include at least one merge column.")

            # This path also requires an object identifier column to count objects
            # per strata.
            if not object_col:
                raise ValueError("object_col must be a non-empty column name.")

            # specify query to get the columns needed for counting cells per group
            query_cols = ", ".join([*merge_cols, object_col])
            query = f"select {query_cols} from {compartment}"

            # count the number of cells per group by merging image and compartment data
            count_df = self.image_df.merge(
                pd.read_sql(sql=query, con=self.conn), how="inner", on=merge_cols
            )
            count_df = (
                count_df
                .groupby(self.strata)[object_col]
                .count()
                .reset_index()
                .rename({object_col: "cell_count"}, axis="columns")
            )

        return count_df

    def subsample_profiles(
        self, df: pd.DataFrame, rename_col: bool = True
    ) -> pd.DataFrame:
        """Sample a Pandas DataFrame given subsampling information.

        Parameters
        ----------
        df : pd.DataFrame
            DataFrame of a single cell profile.
        rename_col : bool, default True
            Whether or not to rename the columns.

        Returns
        -------
        pd.DataFrame
            A subsampled pandas dataframe of single cell profiles.
        """

        if self.subsampling_random_state is None:
            random_state = np.random.randint(0, 10000, size=1)[0]
            self.set_subsample_random_state(random_state)

        if self.subsample_frac == 1:
            output_df = pd.DataFrame.sample(
                df,
                n=int(self.subsample_n) if self.subsample_n is not None else None,
                replace=True,
                random_state=int(self.subsampling_random_state)
                if self.subsampling_random_state is not None
                else None,
            )
        else:
            output_df = pd.DataFrame.sample(
                df,
                frac=self.subsample_frac,
                random_state=int(self.subsampling_random_state)
                if self.subsampling_random_state is not None
                else None,
            )

        if rename_col:
            output_df = output_df.rename(self.linking_col_rename, axis="columns")

        return output_df

    def get_subsample(
        self,
        df: Optional[pd.DataFrame] = None,
        compartment: str = "cells",
        rename_col: bool = True,
    ):
        """Apply the subsampling procedure.

        Parameters
        ----------
        df : pd.DataFrame
            DataFrame of a single cell profile.
        compartment : str, default "cells"
            The compartment to process.
        rename_col : bool, default True
            Whether or not to rename the columns.

        Returns
        -------
        None
            Nothing is returned.
        """

        check_compartments(compartment)

        query_cols = ", ".join([*self.merge_cols, "ObjectNumber"])
        query = f"select {query_cols} from {compartment}"

        # Load query and merge with image_df
        if df is None:
            df = pd.read_sql(sql=query, con=self.conn)

        query_df = self.image_df.merge(df, how="inner", on=self.merge_cols)

        self.subset_data_df = (
            query_df
            .groupby(self.strata)
            .apply(
                lambda x: self.subsample_profiles(
                    pd.DataFrame(x), rename_col=rename_col
                )
            )
            .reset_index(drop=True)
        )

        self.is_subset_computed = True

    def count_sql_table_rows(self, table: str):
        """Count total number of rows for a table."""
        (num_rows,) = next(self.conn.execute(text(f"SELECT COUNT(*) FROM {table}")))
        return num_rows

    def get_sql_table_col_names(self, table: str):
        """Get column names from the database."""
        ptr = self.conn.execute(text(f"SELECT * FROM {table} LIMIT 1")).cursor
        col_names = [obj[0] for obj in ptr.description]

        return col_names

    def split_column_categories(self, col_names: list[str]):
        """Split a list of column names into feature and metadata columns lists."""
        feat_cols = []
        meta_cols = []
        for col in col_names:
            if col.lower().startswith(tuple(self.compartments)):
                feat_cols.append(col)
            else:
                meta_cols.append(col)

        return meta_cols, feat_cols

    def load_compartment(self, compartment: str) -> pd.DataFrame:
        """Creates the compartment dataframe.

        Note: makes use of default_datatype_float attribute
        for setting a default floating point datatype.

        Parameters
        ----------
        compartment : str
            The compartment to process.

        Returns
        -------
        pd.DataFrame
            Compartment dataframe.
        """

        # Get data useful to pre-alloc memory
        num_cells = self.count_sql_table_rows(compartment)
        col_names = self.get_sql_table_col_names(compartment)
        if self.features != "infer":  # allow to get only some features
            col_names = [x for x in col_names if x in self.features]
        meta_cols, feat_cols = self.split_column_categories(col_names)
        num_meta, num_feats = len(meta_cols), len(feat_cols)

        # Use pre-allocated np.array for feature data
        feats = np.empty(
            shape=(num_cells, num_feats), dtype=self.default_datatype_float
        )
        # Use pre-allocated pd.DataFrame for metadata
        metas = pd.DataFrame(columns=meta_cols, index=range(num_cells))

        # Query database for selected columns of chosen compartment
        columns = ", ".join(meta_cols + feat_cols)
        query_result = self.conn.execute(text(f"select {columns} from {compartment}"))

        # Load data row by row for both meta information and features
        for i, row in enumerate(query_result):
            metas.iloc[i] = cast(pd.Series, row[:num_meta])
            feats[i] = row[num_meta:]

        # Return concatenated data and metainformation of compartment
        return pd.concat([metas, pd.DataFrame(columns=feat_cols, data=feats)], axis=1)

    def aggregate_compartment(
        self,
        compartment: str,
        compute_subsample: bool = False,
        compute_counts: bool = False,
        add_image_features: bool = False,
        n_aggregation_memory_strata: int = 1,
    ) -> pd.DataFrame:
        """Aggregate morphological profiles. Uses pycytominer.aggregate()

        Parameters
        ----------
        compartment : str
            Compartment to aggregate.
        compute_subsample : bool, default False
            Whether or not to subsample.
        compute_counts : bool, default False
            Whether or not to compute the number of objects in each compartment
            and the number of fields of view per well.
        add_image_features : bool, default False
            Whether or not to add image features.
        n_aggregation_memory_strata : int, default 1
            Number of unique strata to pull from the database into working memory
            at once.  Typically 1 is fastest.  A larger number uses more memory.
            For example, if aggregating by "well", then n_aggregation_memory_strata=1
            means that one "well" will be pulled from the SQLite database into
            memory at a time.

        Returns
        -------
        pd.DataFrame
            DataFrame of aggregated profiles.
        """

        check_compartments(compartment)

        if (self.subsample_frac < 1 or self.subsample_n != "all") and compute_subsample:
            self.get_subsample(compartment=compartment)

        # Load image data if not already loaded
        if not self.image_data_loaded:
            self.load_image(image_table_name=self.image_table_name)

        # Iteratively call aggregate() on chunks of the full compartment table
        object_dfs: list[Union[pd.DataFrame, str, None]] = []
        for compartment_df in self._compartment_df_generator(
            compartment=compartment,
            n_aggregation_memory_strata=n_aggregation_memory_strata,
        ):
            population_df = self.image_df.merge(
                compartment_df,
                how="inner",
                on=self.merge_cols,
            ).rename(self.linking_col_rename, axis="columns")

            if self.features == "infer":
                aggregate_features: Union[str, list[str]] = infer_cp_features(
                    population_df, compartments=compartment
                )
            else:
                aggregate_features = self.features

            partial_object_df = aggregate(
                profiles=population_df,
                strata=self.strata,
                compute_object_count=compute_counts,
                operation=self.aggregation_operation,
                subset_data_df=self.subset_data_df,
                features=aggregate_features,
                object_feature=self.object_feature,
            )

            if compute_counts and self.fields_of_view_feature not in self.strata:
                fields_count_df = aggregate_fields_count(
                    self.image_df, self.strata, self.fields_of_view_feature
                )

                if add_image_features:
                    # ensure image features are loaded
                    if self.image_feature_categories is None:
                        raise ValueError(
                            "image_feature_categories must be specified if add_image_features is True"
                        )

                    fields_count_df = aggregate_image_features(
                        fields_count_df,
                        self.image_features_df,
                        self.image_feature_categories,
                        self.image_cols,
                        self.strata,
                        self.aggregation_operation,
                    )

                # check that aggregate_image_features returned a dataframe
                if not isinstance(fields_count_df, pd.DataFrame):
                    raise RuntimeError(
                        "aggregate_image_features() did not return a DataFrame"
                    )
                if not isinstance(partial_object_df, pd.DataFrame):
                    raise RuntimeError("aggregate() did not return a DataFrame")

                partial_object_df = fields_count_df.merge(
                    partial_object_df,
                    on=self.strata,
                    how="right",
                )

                # Separate all the metadata and feature columns.
                metadata_cols = infer_cp_features(partial_object_df, metadata=True)
                feature_cols = infer_cp_features(partial_object_df, image_features=True)

                partial_object_df = partial_object_df.reindex(
                    columns=metadata_cols + feature_cols
                )

            object_dfs.append(partial_object_df)

        # check that all entries in object_dfs are DataFrames (aggregate may return str's or None)
        if not all(isinstance(df, pd.DataFrame) for df in object_dfs):
            raise RuntimeError("object_dfs contains non-DataFrame entries")

        # Concatenate one or more aggregated dataframes row-wise into final output
        object_df = pd.concat(cast(list[pd.DataFrame], object_dfs), axis=0).reset_index(
            drop=True
        )

        return object_df

    def _compartment_df_generator(
        self,
        compartment: str,
        n_aggregation_memory_strata: int = 1,
    ):
        """A generator function that returns chunks of the entire compartment
        table from disk.

        We want to return dataframes with all compartment entries within unique
        combinations of self.merge_cols when aggregated by self.strata

        Parameters
        ----------
        compartment : str
            Compartment to aggregate.
        n_aggregation_memory_strata : int, default 1
            Number of unique strata to pull from the database into working memory
            at once.  Typically 1 is fastest.  A larger number uses more memory.

        Returns
        -------
        image_df : Iterator[pd.DataFrame]
            A generator whose __next__() call returns a chunk of the compartment
            table, where rows comprising a unique aggregation stratum are not split
            between chunks, and thus groupby aggregations are valid

        """

        if not (n_aggregation_memory_strata > 0):
            raise ValueError(
                "Number of strata to pull into memory at once (n_aggregation_memory_strata) must be > 0"
            )

        # Obtain data types of all columns of the compartment table
        cols = "*"
        compartment_row1 = pd.read_sql(
            sql=f"select {cols} from {compartment} limit 1",
            con=self.conn,
        )
        all_columns = compartment_row1.columns
        if self.features != "infer":  # allow to get only some features
            all_columns = all_columns[all_columns.isin(pd.Index(self.features))]

        typeof_str = ", ".join([f"typeof({x})" for x in all_columns])
        compartment_dtypes = pd.read_sql(
            sql=f"select {typeof_str} from {compartment} limit 1",
            con=self.conn,
        )
        # Strip the characters "typeof(" from the beginning and ")" from the end of
        # compartment column names returned by SQLite
        strip_typeof = lambda s: s[7:-1]
        dtype_dict = dict(
            zip(
                [strip_typeof(s) for s in compartment_dtypes.columns],  # column names
                compartment_dtypes.iloc[0].values,  # corresponding data types
            )
        )

        # Obtain all valid strata combinations, and their merge_cols values
        df_unique_mergecols = (
            self
            .image_df[self.strata + self.merge_cols]
            .groupby(self.strata)
            .agg(lambda s: np.unique(s).tolist())  # type: ignore[misc]
            .reset_index(drop=True)
        )

        # Group the unique strata values into a list of SQLite condition strings
        # Find unique aggregated strata for the output
        strata_conditions = _sqlite_strata_conditions(
            df=df_unique_mergecols,
            dtypes=dtype_dict,
            n=n_aggregation_memory_strata,
        )

        # The generator, for each group of compartment values
        for strata_condition in strata_conditions:
            specific_compartment_query = (
                f"select {cols} from {compartment} where {strata_condition}"
            )
            image_df_chunk = pd.read_sql(sql=specific_compartment_query, con=self.conn)
            yield image_df_chunk

    def merge_single_cells(
        self,
        compute_subsample: bool = False,
        sc_output_file: Optional[str] = None,
        compression_options: Optional[Union[str, dict]] = "infer",
        float_format: Optional[str] = None,
        single_cell_normalize: bool = False,
        normalize_args: Optional[dict] = None,
        platemap: Optional[Union[str, pd.DataFrame]] = None,
        **kwargs,
    ) -> Union[pd.DataFrame, str]:
        """Given the linking columns, merge single cell data. Normalization is also supported.

        Parameters
        ----------
        compute_subsample : bool, default False
            Whether or not to compute subsample.
        sc_output_file : str, optional
            The name of a file to output.
        compression_options : str, optional
            Compression arguments as input to pandas.to_csv() with pandas version >= 1.2.
            None turns compression off and raises a ValueError for a ".gz" filename.
        float_format : str, optional
            Decimal precision to use in writing output file.
        single_cell_normalize : bool, default False
            Whether or not to normalize the single cell data.
        normalize_args : dict, optional
            Additional arguments passed as input to pycytominer.normalize().
        platemap: str or pd.DataFrame, default None
            optional platemap filepath str or pd.DataFrame to be used with results via annotate

        Returns
        -------
        pd.DataFrame or str
            if output_file=None returns a Pandas dataframe
            else will write to file and return the filepath of the file
        """

        # fail before the compute, not after it
        if sc_output_file is not None:
            check_gz_compression(
                sc_output_file, kwargs.get("output_type"), compression_options
            )

        # Load the single cell dataframe by merging on the specific linking columns
        left_compartment_loaded = False
        linking_check_cols = []
        merge_suffix_rename = []
        for left_compartment in self.compartment_linking_cols:
            for right_compartment in self.compartment_linking_cols[left_compartment]:
                # Make sure only one merge per combination occurs
                linking_check = "-".join(sorted([left_compartment, right_compartment]))
                if linking_check in linking_check_cols:
                    continue

                # Specify how to indicate merge suffixes
                merge_suffix: tuple[Optional[str], Optional[str]] = (
                    f"_{left_compartment}",
                    f"_{right_compartment}",
                )
                merge_suffix_rename += list(merge_suffix)
                left_link_col = self.compartment_linking_cols[left_compartment][
                    right_compartment
                ]
                right_link_col = self.compartment_linking_cols[right_compartment][
                    left_compartment
                ]

                if not left_compartment_loaded:
                    sc_df = self.load_compartment(compartment=left_compartment)

                    if compute_subsample:
                        # Sample cells proportionally by self.strata
                        self.get_subsample(df=sc_df, rename_col=False)

                        # Guard for None defaults supplied at instantiation
                        if self.subset_data_df is None:
                            raise RuntimeError(
                                "get_subsample() did not set subset_data_df"
                            )
                        if self.image_df is None:
                            raise RuntimeError("get_subsample() did not set image_df")

                        subset_logic_df = self.subset_data_df.drop(
                            self.image_df.columns, axis="columns"
                        )

                        sc_df = subset_logic_df.merge(
                            sc_df, how="left", on=subset_logic_df.columns.tolist()
                        ).reindex(sc_df.columns, axis="columns")

                    left_compartment_loaded = True

                sc_df = sc_df.merge(
                    self.load_compartment(compartment=right_compartment),
                    left_on=[*self.merge_cols, left_link_col],
                    right_on=[*self.merge_cols, right_link_col],
                    suffixes=merge_suffix,
                )

                linking_check_cols.append(linking_check)

        # Add metadata prefix to merged suffixes
        full_merge_suffix_rename = []
        full_merge_suffix_original = []
        for col_name in self.merge_cols + list(self.linking_col_rename.keys()):
            full_merge_suffix_original.append(col_name)
            full_merge_suffix_rename.append(f"Metadata_{col_name}")

        for col_name in self.merge_cols + list(self.linking_col_rename.keys()):
            for suffix in set(merge_suffix_rename):
                full_merge_suffix_original.append(f"{col_name}{suffix}")
                full_merge_suffix_rename.append(f"Metadata_{col_name}{suffix}")

        self.full_merge_suffix_rename = dict(
            zip(full_merge_suffix_original, full_merge_suffix_rename)
        )

        # Add image data to single cell dataframe
        if not self.image_data_loaded:
            self.load_image(image_table_name=self.image_table_name)

        sc_df = (
            self.image_df
            .merge(sc_df, on=self.merge_cols, how="right")
            # pandas rename performance may be improved using copy=False, inplace=False
            # reference: https://ryanlstevens.github.io/2022-05-06-pandasColumnRenaming/
            .rename(self.linking_col_rename, axis="columns", copy=False, inplace=False)
            .rename(
                self.full_merge_suffix_rename, axis="columns", copy=False, inplace=False
            )
        )
        if single_cell_normalize:
            # Infering features is tricky with non-canonical data
            if normalize_args is None:
                normalize_args = {}
                features = infer_cp_features(sc_df, compartments=self.compartments)
            elif ("features" not in normalize_args) or (
                normalize_args["features"] == "infer"
            ):
                features = infer_cp_features(sc_df, compartments=self.compartments)
            else:
                features = normalize_args["features"]

            normalize_args["features"] = features

            # ignore mypy warnings below as these reference root package imports
            sc_df = normalize(profiles=sc_df, **normalize_args)  # type: ignore[operator]

        # In case platemap metadata is provided, use pycytominer.annotate for metadata
        if platemap is not None:
            # ignore mypy warnings below as these reference root package imports
            sc_df = annotate(  # type: ignore[operator]
                profiles=sc_df, platemap=platemap, output_file=None, **kwargs
            )

        # if output argument is provided, call it using df_merged_sc and kwargs
        if sc_output_file is not None:
            return output(
                df=sc_df,
                output_filename=sc_output_file,
                compression_options=compression_options,
                float_format=float_format,
                **kwargs,
            )
        else:
            return sc_df

    def aggregate_profiles(
        self,
        compute_subsample: bool = False,
        output_file: Optional[str] = None,
        compression_options: Optional[Union[str, dict]] = "infer",
        float_format: Optional[str] = None,
        n_aggregation_memory_strata: int = 1,
        **kwargs,
    ):
        """Aggregate and merge compartments. This is the primary entry to this class.

        Parameters
        ----------
        compute_subsample : bool, default False
            Whether or not to compute subsample. compute_subsample must be specified to perform subsampling.
            The function aggregate_profiles(compute_subsample=True) will apply subsetting even if subsample is initialized.
        output_file : str, optional
            The name of a file to output. We recommended that, if provided, the output file be suffixed with "_augmented".
        compression_options : str, optional
            Compression arguments as input to pandas.to_csv() with pandas version >= 1.2.
            None turns compression off and raises a ValueError for a ".gz" filename.
        float_format : str, optional
            Decimal precision to use in writing output file.
        n_aggregation_memory_strata : int, default 1
            Number of unique strata to pull from the database into working memory
            at once.  Typically 1 is fastest.  A larger number uses more memory.

        Returns
        -------
        pd.DataFrame or str
            if output_file=None) returns a Pandas dataframe
            else will write to file and return the filepath of the file
        """

        if output_file is not None:
            self.set_output_file(output_file)

        # fail before the compute, not after it
        if self.output_file is not None:
            check_gz_compression(
                self.output_file, kwargs.get("output_type"), compression_options
            )

        for compartment_idx, compartment in enumerate(self.compartments):
            if compartment_idx == 0:
                aggregated = self.aggregate_compartment(
                    compartment=compartment,
                    compute_subsample=compute_subsample,
                    compute_counts=True,
                    add_image_features=self.add_image_features,
                    n_aggregation_memory_strata=n_aggregation_memory_strata,
                )
            else:
                aggregated = aggregated.merge(
                    self.aggregate_compartment(
                        compartment=compartment,
                        n_aggregation_memory_strata=n_aggregation_memory_strata,
                    ),
                    on=self.strata,
                    how="inner",
                )

        self.is_aggregated = True

        if self.output_file is not None:
            return output(
                df=aggregated,
                output_filename=self.output_file,
                compression_options=compression_options,
                float_format=float_format,
                **kwargs,
            )
        else:
            return aggregated


def _sqlite_strata_conditions(df: pd.DataFrame, dtypes: dict[str, str], n: int = 1):
    """Given a dataframe where columns are merge_cols and rows are unique
    value combinations that appear as aggregation strata, return a list
    of strings which constitute valid SQLite conditional statements.

    Parameters
    ----------
    df : pd.DataFrame
        A dataframe where columns are merge_cols and rows represent
        unique aggregation strata of the compartment table
    dtypes : dict[str, str]
        Dictionary to look up SQLite datatype based on column name
    n : int
        Number of rows of the input df to combine in each output
        conditional statement. n=1 means each row of the input will
        correspond to one string in the output list. n=2 means one
        string in the output list is comprised of two rows from the
        input df.

    Returns
    -------
    grouped_conditions : list[str]
        A list of strings, each string being a valid SQLite conditional

    Examples
    --------
    Suppose df looks like this:
        TableNumber | ImageNumber
        =========================
        [1]         | [1]
        [2]         | [1, 2, 3]
        [3]         | [1, 2]
        [4]         | [1]

    >>> _sqlite_strata_conditions(df, dtypes={'TableNumber': 'integer', 'ImageNumber': 'integer'}, n=1)
    ["(TableNumber in (1) and ImageNumber in (1))",
     "(TableNumber in (2) and ImageNumber in (1, 2, 3))",
     "(TableNumber in (3) and ImageNumber in (1, 2))",
     "(TableNumber in (4) and ImageNumber in (1))"]

    >>> _sqlite_strata_conditions(df, dtypes={'TableNumber': 'text', 'ImageNumber': 'integer'}, n=2)
    ["(TableNumber in ('1') and ImageNumber in (1))
      or (TableNumber in ('2') and ImageNumber in (1, 2, 3))",
     "(TableNumber in ('3') and ImageNumber in (1, 2))
      or (TableNumber in ('4') and ImageNumber in (1))"]
    """
    conditions = []
    for row in df.iterrows():
        series = row[1]
        values = [
            [f"'{a}'" for a in y] if dtypes[x] == "text" else y
            for x, y in zip(series.index, series.values)
        ]  # put quotes around text entries
        condition_list = [
            f"{x} in ({', '.join([str(a) for a in y]) if len(y) > 1 else y[0]})"
            for x, y in zip(series.index, values)
        ]
        conditions.append(f"({' and '.join(condition_list)})")
    grouped_conditions = [
        " or ".join(conditions[i : (i + n)]) for i in range(0, len(conditions), n)
    ]
    return grouped_conditions
