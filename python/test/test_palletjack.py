import unittest
import tempfile
import base64
import ctypes

import palletjack as pj
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe
import pyarrow as pa
import numpy as np
import itertools as it
import pyarrow.fs as fs
import os

n_row_groups = 5
n_columns = 7
chunk_size = 1 # One row group per chunk
current_dir = os.path.dirname(os.path.realpath(__file__))

class InMemoryKmsClient(pe.KmsClient):
    def __init__(self, config):
        super().__init__()
        self.master_keys = config.custom_kms_conf

    def wrap_key(self, key_bytes, master_key_identifier):
        master = self.master_keys[master_key_identifier].encode()
        padded = master * (len(key_bytes) // len(master) + 1)
        return base64.b64encode(bytes(a ^ b for a, b in zip(key_bytes, padded[:len(key_bytes)]))).decode()

    def unwrap_key(self, wrapped_key, master_key_identifier):
        key_bytes = base64.b64decode(wrapped_key)
        master = self.master_keys[master_key_identifier].encode()
        padded = master * (len(key_bytes) // len(master) + 1)
        return bytes(a ^ b for a, b in zip(key_bytes, padded[:len(key_bytes)]))

crypto_factory = pe.CryptoFactory(lambda config: InMemoryKmsClient(config))

def get_kms_connection_config():
    config = pe.KmsConnectionConfig()
    config.custom_kms_conf = {'footer_key': 'masterkey1234567', 'col_key': 'colmaster1234567'}
    return config

def get_table():
    # Generate a random 2D array of floats using NumPy
    # Each column in the array represents a column in the final table
    data = np.random.rand(n_row_groups, n_columns)

    # Convert the NumPy array to a list of PyArrow Arrays, one for each column
    pa_arrays = [pa.array(data[:, i]) for i in range(n_columns)]

    # Optionally, create column names
    column_names = [f'column_{i}' for i in range(n_columns)]

    # Create a PyArrow Table from the Arrays
    return pa.Table.from_arrays(pa_arrays, names=column_names)

class TestPalletJack(unittest.TestCase):

    def test_sorting_columns_follow_column_selection(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = pa.table({f'column_{i}': [1, 2] for i in range(200)})
            sorting_columns = [pq.SortingColumn(0), pq.SortingColumn(2, descending=True, nulls_first=True)]
            pq.write_table(table, path, row_group_size=1, sorting_columns=sorting_columns)
            index_data = pj.generate_metadata_index(path)

            def read_sorting_columns(column_indices):
                metadata = pj.read_metadata(index_data=index_data, column_indices=column_indices)
                return [list(metadata.row_group(rg).sorting_columns) for rg in range(metadata.num_row_groups)]

            first, second = sorting_columns
            moved = pq.SortingColumn(1, descending=True, nulls_first=True)
            self.assertEqual(read_sorting_columns([]), [[first, second]] * 2)
            self.assertEqual(read_sorting_columns([0, 2]), [[first, moved]] * 2)
            self.assertEqual(read_sorting_columns([2, 0]), [[pq.SortingColumn(1), pq.SortingColumn(0, True, True)]] * 2)
            # The order is only known up to the first column which is not selected
            self.assertEqual(read_sorting_columns([0, 1]), [[first]] * 2)
            self.assertEqual(read_sorting_columns([2]), [[]] * 2)
            self.assertEqual(read_sorting_columns([1]), [[]] * 2)
            # Every column selected, and a sorting column moves to a position which takes more bytes to encode
            self.assertEqual(read_sorting_columns(list(range(199, -1, -1))),
                             [[pq.SortingColumn(199), pq.SortingColumn(197, True, True)]] * 2)

    def test_read_metadata_columns_rows(self):

        def validate_reading(parquet_path, index_path, row_groups, column_indices):

            # Passing an empty list to the read_row_groups method is an invalid operation since Arrow 18.0.
            if (len(row_groups) == 0): return

            # Reading using the original metadata
            pr = pq.ParquetReader()
            pr.open(parquet_path)
            org_data = pr.read_row_groups(row_groups)
            if len(column_indices) > 0:                
                org_data = org_data.select(column_indices)

            # Reading using the indexed metadata
            metadata = pj.read_metadata(index_path, row_groups=row_groups, column_indices=column_indices)
            metadata_names = pj.read_metadata(index_path, row_groups=row_groups, column_names=[f'column_{i}' for i in column_indices])

            metadata_names_data = pj.read_metadata(index_data = fs.LocalFileSystem().open_input_stream(index_path).readall()
                                                   , row_groups=row_groups, column_names=[f'column_{i}' for i in column_indices])
            
            self.assertEqual(metadata, metadata_names, f"row_groups={row_groups}, column_indices={column_indices}")
            self.assertEqual(metadata_names_data, metadata_names, f"row_groups={row_groups}, column_indices={column_indices}")

            pr.close()

            pr = pq.ParquetReader()
            pr.open(parquet_path, metadata=metadata)

            pj_data = pr.read_row_groups(list(range(0, len(row_groups))))
            self.assertEqual(org_data, pj_data, f"row_groups={row_groups}, column_indices={column_indices}")

            pr.close()

        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)

            all_columns = list(range(n_columns))
            all_row_groups = list(range(n_row_groups))
            for r in range(4):
                for rp in it.permutations(all_row_groups, r):
                    for c in range(4):
                        for cp in it.permutations(all_columns, c):
                            validate_reading(path, index_path, row_groups = rp, column_indices = cp)

    def test_metadata_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)

            pr = pq.ParquetReader()
            pr.open(path)

            row_groups_columns = [
                ([], []),
                ([], range(n_columns)),
                (range(n_row_groups), []),
                (range(n_row_groups), range(n_columns)),
            ]

            for (row_groups, columns) in row_groups_columns:
                pj_metadata = pj.read_metadata(index_path, row_groups=row_groups, column_indices=columns)
                self.assertEqual(pr.metadata, pj_metadata)

            pr.close()

    def test_reading_non_pyarrow_files(self):
        
            path = os.path.join(current_dir, 'data/no_column_orders.parquet')
            pr = pq.ParquetReader()
            pr.open(path)

            row_groups_columns = [
                ([], []),
                ([], range(pr.metadata.num_columns)),
                (range(pr.metadata.num_row_groups), []),
                (range(pr.metadata.num_row_groups), range(pr.metadata.num_columns)),
            ]

            index_data = pj.generate_metadata_index(path)
            for (row_groups, columns) in row_groups_columns:
                pj_metadata = pj.read_metadata(index_data = index_data, row_groups=row_groups, column_indices=columns)
                self.assertEqual(pr.metadata, pj_metadata)

            pr.close()

    def test_reading_invalid_row_group(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)

            with self.assertRaises(RuntimeError) as context:
                metadata = pj.read_metadata(index_path, [n_row_groups])

            self.assertTrue(f"Requested row_group={n_row_groups}, but only 0-{n_row_groups-1} are available!" in str(context.exception), context.exception)

    def test_reading_invalid_column(self):
            with tempfile.TemporaryDirectory() as tmpdirname:
                path = os.path.join(tmpdirname, "my.parquet")
                table = get_table()

                pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

                index_path = path + '.index'
                pj.generate_metadata_index(path, index_path)

                with self.assertRaises(RuntimeError) as context:
                    metadata = pj.read_metadata(index_path, row_groups=[], column_indices=[n_columns])
                self.assertTrue(f"Requested column={n_columns}, but only 0-{n_columns-1} are available!" in str(context.exception), context.exception)

                with self.assertRaises(RuntimeError) as context:
                    metadata = pj.read_metadata(index_path, row_groups=[], column_names=["no_such_column"])
                self.assertTrue("Couldn't find a column with a name 'no_such_column'!" in str(context.exception), context.exception)

                with self.assertRaises(RuntimeError) as context:
                    metadata = pj.read_metadata(index_path, row_groups=[], column_indices=[n_columns], column_names=["n_columns0"])
                self.assertTrue("Cannot specify both column indices and column names at the same time!" in str(context.exception), context.exception)

    def test_reading_invalid_index_file(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            with self.assertRaises(Exception) as context:
                metadata = pj.read_metadata(path, [0])

            self.assertTrue(f"File '{path}' has unexpected format!" in str(context.exception), context.exception)

    def test_reading_missing_index_file(self):
            with self.assertRaises(Exception) as context:
                metadata = pj.read_metadata("not_existing_file.parquet.index", [0])

            self.assertTrue(f"IOError: Failed to open local file 'not_existing_file.parquet.index'" in str(context.exception), context.exception)

    def test_index_file_golden_master(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            index_path = os.path.join(tmpdirname, 'my.parquet.index')
            path = os.path.join(current_dir, 'data/golden_master.parquet')
            expected_index_path = os.path.join(current_dir, 'data/golden_master.parquet.index')
            pj.generate_metadata_index(path, index_path)

            # Read the expected output
            with open(expected_index_path, 'rb') as file:
                expected_output = file.read()

            # Read the expected output
            with open(index_path, 'rb') as file:
                actual_output = file.read()

            # Compare the actual output to the expected output
            self.assertEqual(actual_output, expected_output)

            pr = pq.ParquetReader()
            pr.open(path)
            metadata = pr.metadata
            row_groups = metadata.num_row_groups
            pr.close()

            for r in range(0, row_groups):

                # Reading using the original metadata
                pr = pq.ParquetReader()
                pr.open(path)
                res_data_org = pr.read_row_groups([r], use_threads=False)
                pr.close()

                # Reading using the indexed metadata
                metadata = pj.read_metadata(expected_index_path, row_groups = [r])
                pr = pq.ParquetReader()
                pr.open(path, metadata=metadata)

                res_data_index = pr.read_row_groups([0], use_threads=False)
                self.assertEqual(res_data_org, res_data_index, f"Row={r}")
                pr.close()

    def test_read_schema(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)

            pr = pq.ParquetReader()
            pr.open(path)
            expected_schema = pr.metadata.schema.to_arrow_schema()
            pr.close()

            # Full schema from file
            schema = pj.read_schema(index_path)
            self.assertEqual(schema, expected_schema)

            # Filtered by column_indices
            for c in range(n_columns):
                schema_col = pj.read_schema(index_path, column_indices=[c])
                self.assertEqual(len(schema_col), 1)
                self.assertEqual(schema_col.field(0), expected_schema.field(c))

            # Filtered by column_names
            for c in range(n_columns):
                name = f'column_{c}'
                schema_name = pj.read_schema(index_path, column_names=[name])
                self.assertEqual(len(schema_name), 1)
                self.assertEqual(schema_name.field(0).name, name)

            # Multiple columns
            indices = [0, 2, 4]
            schema_multi = pj.read_schema(index_path, column_indices=indices)
            self.assertEqual(len(schema_multi), len(indices))
            for i, idx in enumerate(indices):
                self.assertEqual(schema_multi.field(i), expected_schema.field(idx))

    def test_read_schema_errors(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)

            with self.assertRaises(RuntimeError):
                pj.read_schema(index_path, column_indices=[n_columns])

            with self.assertRaises(RuntimeError):
                pj.read_schema(index_path, column_names=["no_such_column"])

            with self.assertRaises(RuntimeError):
                pj.read_schema(index_path, column_indices=[0], column_names=["column_0"])

    def test_read_schema_non_pyarrow_files(self):
            path = os.path.join(current_dir, 'data/no_column_orders.parquet')
            pr = pq.ParquetReader()
            pr.open(path)
            expected_schema = pr.metadata.schema.to_arrow_schema()
            pr.close()

            index_data = pj.generate_metadata_index(path)
            schema = pj.read_schema(index_data=index_data)
            self.assertEqual(schema, expected_schema)

    def test_inmemory_index_data(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "my.parquet")
            table = get_table()

            pq.write_table(table, path, row_group_size=chunk_size, use_dictionary=False, write_statistics=False, store_schema=False)

            index_path = path + '.index'
            pj.generate_metadata_index(path, index_path)
            index_data1 = pj.generate_metadata_index(path)
            index_data2 = fs.LocalFileSystem().open_input_stream(index_path).readall()
            # Compare the actual output to the expected output
            self.assertEqual(index_data1, index_data2)

    def test_c_api_capsule(self):
        name = b"palletjack.palletjack_capi"
        # Local prototypes, setting argtypes on ctypes.pythonapi functions would change them for the whole process
        is_valid = ctypes.PYFUNCTYPE(ctypes.c_int, ctypes.py_object, ctypes.c_char_p)(("PyCapsule_IsValid", ctypes.pythonapi))
        capsule_import = ctypes.PYFUNCTYPE(ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int)(("PyCapsule_Import", ctypes.pythonapi))

        self.assertTrue(is_valid(pj.palletjack_capi, name))
        # PyCapsule_Import resolves the name as an attribute path, so this also checks the name matches the location
        capi = capsule_import(name, 0)
        self.assertIsNotNone(capi)

        class PalletJackCAPI(ctypes.Structure):
            _fields_ = [("version", ctypes.c_int)] + [
                (f, ctypes.c_void_p) for f in ["GenerateMetadataIndexToBufferV1", "GenerateMetadataIndexToFileV1", "ReadMetadataFromBufferV1", "ReadMetadataFromFileV1"]]

        table = PalletJackCAPI.from_address(capi)
        self.assertEqual(table.version, 1)
        functions = [getattr(table, f) for f, _ in PalletJackCAPI._fields_[1:]]
        self.assertTrue(all(functions))
        self.assertEqual(len(set(functions)), len(functions))

    def test_encrypted_footer_parquet(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "encrypted_footer.parquet")
            table = get_table()
            enc_config = pe.EncryptionConfiguration(
                footer_key='footer_key',
                uniform_encryption=True,
                plaintext_footer=False,
            )
            enc_props = crypto_factory.file_encryption_properties(get_kms_connection_config(), enc_config)
            pq.write_table(table, path, row_group_size=chunk_size, encryption_properties=enc_props)

            with self.assertRaises(RuntimeError) as context:
                pj.generate_metadata_index(path)
            self.assertIn("Could not read encrypted metadata, no decryption found in reader's properties", str(context.exception))

    def test_encrypted_column_metadata_parquet(self):
        with tempfile.TemporaryDirectory() as tmpdirname:
            path = os.path.join(tmpdirname, "encrypted_plaintext_footer.parquet")
            table = get_table()
            enc_config = pe.EncryptionConfiguration(
                footer_key='footer_key',
                column_keys={'col_key': [f'column_{i}' for i in range(n_columns)]},
                plaintext_footer=True,
            )
            props = crypto_factory.file_encryption_properties(get_kms_connection_config(), enc_config)
            pq.write_table(table, path, row_group_size=chunk_size, encryption_properties=props)

            with self.assertRaises(RuntimeError) as context:
                pj.generate_metadata_index(path)
            self.assertIn("Encrypted column metadata is not supported:", str(context.exception))

if __name__ == '__main__':
    unittest.main()
    # unittest.main(argv=['first-arg-is-ignored', '-k', 'TestPalletJack.test_encrypted_footer_parquet'])

